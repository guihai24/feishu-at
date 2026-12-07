"""Durable checkpoints preserve real dependency and execution identity."""
from dataclasses import replace
from threading import Event
import json
import pytest
from collab_probe.coordinator import Coordinator
from collab_probe.ledger import Ledger
from collab_probe.runtime import Runtime, EngineOutput
from collab_probe.task_tools import TaskTools
from test_coordinator import C, raw
from test_runtime import Engine, Sender, settle
from test_task_tools import context


def wait_binding(db, ctx, generation=1):
    from collab_probe.execution_wait import PeerWait
    return PeerWait(ctx.task, db.execution(ctx.task)["attempt"], ctx.session, generation)


def dispatched(db):
    ctx = context(db)
    tools = TaskTools(Coordinator(C, db))
    tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "资料"}]}, ctx)
    return ctx, tools


def test_checkpoint_requires_concrete_binding_and_survives_restart(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx, tools = dispatched(db)
        wait = wait_binding(db, ctx)
        assert db.record_peer_wait(wait)
        assert not db.record_peer_wait(wait)
        assert db.execution("p")["state"] == "waiting"
        assert db.peer_wait("p")["generation"] == 1
    with Ledger(tmp_path / "db") as db:
        db.recover_interrupted()
        assert db.job("p")["state"] == "waiting"
        assert db.execution("p")["final_response"] is None
        assert not db.claim_job_resume("p")


@pytest.mark.parametrize("field,value", [("task", "foreign"), ("attempt", "foreign"), ("session", "foreign"), ("generation", 2)])
def test_checkpoint_rejects_wrong_identity_without_changing_state(tmp_path, field, value):
    with Ledger(tmp_path / "db") as db:
        ctx, tools = dispatched(db)
        assert not db.record_peer_wait(replace(wait_binding(db, ctx), **{field: value}))
        assert db.execution("p")["state"] == "bound"
        assert db.peer_wait("p") is None


def test_ready_before_checkpoint_and_resume_claim_is_once_per_generation(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx, tools = dispatched(db)
        child = db.outgoing()[0]["envelope"]
        db.accept(C.scope, "result", replace(child, event_id="result", kind="result", from_agent="hermes", to_agent="codex", body="真实资料"))
        assert db.record_peer_wait(wait_binding(db, ctx))
        assert db.claim_job_resume("p")
        assert not db.claim_job_resume("p")
        assert tools.call("collab_results", {"generation": 1}, ctx)["results"][0]["body"] == "真实资料"
        tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "复核"}]}, ctx)
        assert db.record_peer_wait(wait_binding(db, ctx, 2))
        assert db.peer_wait("p")["generation"] == 2
        assert not db.claim_job_resume("p")


def test_unknown_dispatch_blocks_checkpoint_and_keeps_audit(tmp_path):
    with Ledger(tmp_path / "db") as db:
        ctx, tools = dispatched(db)
        sending = db.claim_outgoing()
        db.unknown_send(sending["event_id"])
        assert not db.record_peer_wait(wait_binding(db, ctx))
        assert db.block_execution("p", "a1", "delivery_unknown")
        assert db.execution("p")["state"] == "blocked"
        assert db.outgoing()[0]["state"] == "unknown"
        assert db.execution("p")["final_response"] is None


def test_technical_timeout_is_blocked_and_never_replays_prompt(tmp_path):
    calls = []
    def crash(tools, ctx, prompt):
        calls.append(prompt)
        raise TimeoutError("provider state unknown")
    with Runtime(C, tmp_path, Engine(crash), Sender()) as runtime:
        root = runtime.run_local("original prompt")
        settle(runtime, lambda: runtime.ledger.job(root)["state"] == "blocked")
        assert runtime.ledger.execution(root)["attempt"]
        assert runtime.ledger.execution(root)["final_response"] is None
    with Runtime(C, tmp_path, Engine(crash), Sender()) as reopened:
        reopened.tick()
        assert reopened.ledger.job(root)["state"] == "blocked"
    assert calls == ["original prompt"]


def test_waiting_future_cleanup_cannot_overlap_result_resume(tmp_path):
    cleanup_entered, release = Event(), Event()
    def dispatch(tools, ctx, prompt):
        tools.call("collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]}, ctx)
        return EngineOutput("", [])
    class CleanupRuntime(Runtime):
        def _execute(self, task, attempt, resume_generation=None):
            result = super()._execute(task, attempt, resume_generation)
            if resume_generation is None:
                cleanup_entered.set()
                release.wait(3)
            return result
    engine = Engine(dispatch)
    with CleanupRuntime(C, tmp_path, engine, Sender()) as runtime:
        root = runtime.run_local("parent")
        runtime.tick()
        try:
            assert cleanup_entered.wait(1)
            child = runtime.ledger.outgoing()[0]["envelope"]
            runtime.ingest(raw(C, replace(child, event_id="r", kind="result", from_agent="hermes", to_agent="codex", body="真实")))
            runtime.tick()
            assert engine.resumed == []
            assert runtime.ledger.job(root)["state"] == "waiting"
        finally:
            release.set()
        settle(runtime, lambda: runtime.ledger.job(root)["state"] == "completed")
        assert len(engine.resumed) == 1


def test_completed_execution_cannot_gain_a_wait_or_be_blocked(tmp_path):
    with Ledger(tmp_path/'db') as db:
        ctx, tools = dispatched(db)
        child=db.outgoing()[0]['envelope']
        db.accept(C.scope,'done',replace(child,event_id='done',kind='result',from_agent='hermes',to_agent='codex',body='ok'))
        tools.call('collab_results',{'generation':1},ctx)
        db.save_job_output('p','a1','actual final',[],'completed')
        assert not db.record_peer_wait(wait_binding(db,ctx))
        assert not db.block_execution('p','a1','late error')
        assert db.execution('p')['final_response']=='actual final'


def test_recovery_of_unclaimed_wait_uses_original_attempt_but_claimed_resume_blocks(tmp_path):
    with Ledger(tmp_path/'db') as db:
        ctx, tools=dispatched(db)
        assert db.record_peer_wait(wait_binding(db,ctx))
        child=db.outgoing()[0]['envelope']
        db.accept(C.scope,'done',replace(child,event_id='done',kind='result',from_agent='hermes',to_agent='codex',body='actual'))
        assert db.claim_job_resume('p')
    with Ledger(tmp_path/'db') as db:
        db.recover_interrupted()
        assert db.job('p')['state']=='blocked'
        assert db.execution('p')['attempt']=='a1'
        assert db.peer_wait('p')['state']=='claimed'
        assert not db.claim_job_resume('p')


def test_shared_local_linkage_survives_reopen_without_guessing_black_box_short_tag(tmp_path):
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import AGY_EP as A, CODEX_EP as B
    shared=SharedTaskLedger(tmp_path/'shared.db')
    try:
        row=shared.create_dispatch(root_id='upstream-root',parent_task_id=None,chat_id=A.chat_id,from_bot=A.app_id,to_bot=B.app_id,
            from_agent=A.agent,to_agent=B.agent,brief_ref='nested')
        shared.bind_dispatch_message(task_id=row['task_id'],message_id='dispatch-mid')
        def wait(tools,ctx,prompt):
            tools.call('collab_dispatch',{'tasks':[{'agent':A.agent,'body':'help'}]},ctx)
            return EngineOutput('',[])
        with Runtime(B,tmp_path/'worker',Engine(wait),Sender(),natural_collab=True,shared_ledger=shared) as runtime:
            root=runtime.run_peer_natural(peer_alias=A.agent,peer_open_id=B.bindings[A.agent],prompt='do work',message_id='dispatch-mid',chat_id=B.chat_id)
            assert runtime.ledger.peer_link(root)['shared_task_id']==row['task_id']
            assert runtime.ledger.peer_link(root)['root_id']=='upstream-root'
            # Host ancestor guard prevents direct-requester dispatch, so keep the
            # durable link before a native execution instead of fabricating a wait.
        with Runtime(B,tmp_path/'worker',Engine(),Sender(),natural_collab=True,shared_ledger=shared) as runtime:
            assert runtime.ledger.peer_link(root)['source_message_id']=='dispatch-mid'
            local=runtime.run_peer_natural(peer_alias=A.agent,peer_open_id=B.bindings[A.agent],prompt='任务ABCD external request',message_id='external-mid',chat_id=B.chat_id)
            assert runtime.ledger.peer_link(local)['short_tag']=='ABCD'
            assert runtime.ledger.peer_link(local)['shared_task_id'] is None
    finally:
        shared.close()


def test_new_task_in_waiting_conversation_gets_its_own_native_session(tmp_path):
    class Conversations(Engine):
        continuations=[]
        def set_continuation(self,task,owner,session):
            self.continuations.append((task,owner,session))
    def dispatch(tools,ctx,prompt):
        if prompt=='first':
            tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'research'}]},ctx)
            return EngineOutput('',[])
        return EngineOutput('independent actual answer',[])
    engine=Conversations(dispatch)
    with Runtime(C,tmp_path,engine,Sender()) as runtime:
        first=runtime.run_local('first',message_id='old-msg',chat_id=C.chat_id,thread_key='conversation')
        settle(runtime,lambda:runtime.ledger.job(first)['state']=='waiting')
        checkpoint=runtime.ledger.peer_wait(first)
        second=runtime.run_local('second',message_id='new-msg',chat_id=C.chat_id,thread_key='conversation')
        settle(runtime,lambda:runtime.ledger.job(second)['state']=='completed')
        assert engine.continuations==[]
        assert runtime.ledger.peer_wait(first)==checkpoint
        assert runtime.ledger.execution_session(first)['native_session']!=runtime.ledger.execution_session(second)['native_session']


def test_dispatch_unknown_after_wait_marks_technical_block_without_fake_result(tmp_path):
    with Ledger(tmp_path/'db') as db:
        ctx,tools=dispatched(db)
        assert db.record_peer_wait(wait_binding(db,ctx))
        outgoing=db.claim_outgoing();db.unknown_send(outgoing['event_id'])
        assert db.job('p')['state']=='blocked'
        assert db.batch('p',1)['state']=='sealed'
        assert db.execution('p')['final_response'] is None


def test_dual_runtime_late_actual_reply_after_181_seconds_and_new_task_runs_once(tmp_path,monkeypatch):
    import collab_probe.shared_ledger as shared_module
    from collab_probe.root_ingress import RootIngress
    from test_natural_collab import AGY_EP,CODEX_EP,_bot_post_event,DispatchingAgyStub,DirectAnswerCodexStub
    clock=[10000.0]
    monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    class Parent(DispatchingAgyStub):
        prompts=[]
        def run(self,ctx,prompt):
            self.prompts.append(prompt)
            if prompt=='independent':return EngineOutput('independent result',[])
            return super().run(ctx,prompt)
    a_engine=Parent();a_sender=Sender();b_sender=Sender();b_engine=DirectAnswerCodexStub(reply='actual late peer result')
    with Runtime(AGY_EP,tmp_path/'a',a_engine,a_sender,natural_collab=True) as a,Runtime(CODEX_EP,tmp_path/'b',b_engine,b_sender,natural_collab=True) as b:
        ingress_a=RootIngress(a,{'ou_owner'},allow_dm=True);ingress_b=RootIngress(b,{'ou_other'},allow_dm=True)
        root=a.run_local('peer request',requester='ou_owner',message_id='parent-mid',chat_id=AGY_EP.chat_id,thread_key='group:oc_team:ou_owner')
        settle(a,lambda:a.ledger.job(root)['state']=='waiting' and len(a_sender.sent)==1)
        checkpoint=a.ledger.peer_wait(root)
        clock[0]+=181.0
        for _ in range(5):a.tick()
        assert a.ledger.job(root)['state']=='waiting'
        assert a.ledger.db.execute("SELECT count(*) FROM receipts WHERE message LIKE 'timeout:%'").fetchone()[0]==0
        human={'header':{'app_id':AGY_EP.app_id,'event_type':'im.message.receive_v1'},'event':{'sender':{'sender_type':'user','sender_id':{'open_id':'ou_owner'}},
            'message':{'message_id':'new-task-mid','chat_id':'oc_team','chat_type':'group','message_type':'text','content':json.dumps({'text':'@_user_1 /new independent'}),
                       'mentions':[{'key':'@_user_1','id':{'open_id':'ou_agy_self'}}]}}}
        assert ingress_a.ingest(human)=='root'
        settle(a,lambda:len(a_sender.sent)==2)
        assert a.ledger.peer_wait(root)==checkpoint
        assert ingress_b.ingest(_bot_post_event('cli_codex','om_1','ou_agy_in_codex','ou_codex_self',a_sender.sent[0].content))=='peer_natural'
        settle(b,lambda:len(b_sender.sent)==1)
        reply=b_sender.sent[0]
        assert reply.reply_to_message_id=='om_1'
        event=_bot_post_event('cli_agy','actual-peer-reply','ou_codex_in_agy','ou_agy_self',reply.content,parent_id=reply.reply_to_message_id)
        assert ingress_a.ingest(event)=='consumed'
        assert ingress_a.ingest(event)=='ignored'
        settle(a,lambda:a.ledger.job(root)['state']=='completed' and len(a_sender.sent)==3)
        for _ in range(3):a.tick()
        assert len(a_engine.resumed)==1
        assert a_engine.prompts==['peer request','independent']
        assert len(b_engine.seen_prompts)==1
        assert 'actual late peer result' in a_sender.sent[-1].content


def test_deferred_engine_without_actual_session_cannot_checkpoint_wait(tmp_path):
    class Deferred(Engine):deferred_native_session=True
    def run(tools,ctx,prompt):
        tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'work'}]},ctx)
        return EngineOutput('',[])
    with Runtime(C,tmp_path,Deferred(run),Sender()) as runtime:
        root=runtime.run_local('original')
        settle(runtime,lambda:runtime.ledger.job(root)['state']=='blocked')
        assert runtime.ledger.peer_wait(root) is None


def test_reply_to_old_wait_creates_independent_session_owner_and_restores_own_directory(tmp_path):
    from collab_probe.codex_engine import CodexEngine
    class NativeOwners(Engine):
        def __init__(self):
            super().__init__();self.continuations={}
        def set_continuation(self,task,owner,session):self.continuations[task]=(owner,session)
        def session_owner_task(self,task):return self.continuations.get(task,(task,None))[0]
        def engine_session_id(self,task):return 'actual_'+task
        def run(self,ctx,prompt):
            self.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':prompt}]},ctx)
            return EngineOutput('',[])
    engine=NativeOwners();state=tmp_path/'runtime'
    with Runtime(C,state,engine,Sender()) as runtime:
        first=runtime.run_local('first request',message_id='old-msg',chat_id=C.chat_id,thread_key='conversation')
        settle(runtime,lambda:runtime.ledger.job(first)['state']=='waiting')
        first_session=runtime.ledger.execution_session(first)['native_session']
        second=runtime.run_local('second independent request',message_id='new-msg',parent_message_id='old-msg',chat_id=C.chat_id,thread_key='conversation')
        settle(runtime,lambda:runtime.ledger.job(second)['state']=='waiting')
        assert engine.session_owner_task(second)==second
        assert runtime.ledger.execution_session(second)['native_session']!=first_session
        assert runtime.ledger.root_channel(second)['parent_session_task']==second
    with Runtime(C,state,Engine(),Sender()) as reopened:
        second_context=reopened._context(second)
        codex=CodexEngine(tmp_path/'codex',tmp_path/'empty')
        codex.tools=reopened.tools
        codex.restore_wait(second_context,reopened.ledger.execution_session(second)['native_session'])
        assert codex.session_owner_task(second)==second
        assert codex._home_work(second)==codex._work(second)
        assert reopened.ledger.root_channel(first)['parent_session_task']==first
        assert reopened.ledger.execution_session(first)['native_session']==first_session


def peer_assignment(shared):
    from test_natural_collab import AGY_EP,CODEX_EP
    row=shared.create_dispatch(root_id='peer-root',parent_task_id=None,chat_id=CODEX_EP.chat_id,
        from_bot=AGY_EP.app_id,to_bot=CODEX_EP.app_id,from_agent=AGY_EP.agent,to_agent=CODEX_EP.agent,brief_ref='peer work')
    shared.bind_dispatch_message(task_id=row['task_id'],message_id='peer-mid')
    return row,dict(peer_alias=AGY_EP.agent,peer_open_id=CODEX_EP.bindings[AGY_EP.agent],prompt='peer work',message_id='peer-mid',chat_id=CODEX_EP.chat_id)


@pytest.mark.parametrize('lifecycle',['quiescing','closed'])
@pytest.mark.parametrize('shared_status',['pending','acknowledged'])
def test_peer_admission_rejects_inactive_runtime_before_shared_claim(tmp_path,lifecycle,shared_status):
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    shared=SharedTaskLedger(tmp_path/'shared.db')
    runtime=Runtime(CODEX_EP,tmp_path/'runtime',Engine(),Sender(),natural_collab=True,shared_ledger=shared)
    try:
        row,args=peer_assignment(shared)
        if shared_status=='acknowledged':assert shared.acknowledge(row['task_id'])
        before=shared.get(row['task_id'])
        if lifecycle=='closed':runtime.close()
        else:runtime._quiescing=True
        with pytest.raises(RuntimeError,match='closed' if lifecycle=='closed' else 'closing'):
            runtime.run_peer_natural(**args)
        assert shared.get(row['task_id'])==before
        with Ledger(tmp_path/'runtime'/'ledger.sqlite3') as ledger:
            assert ledger.jobs()==[]
            assert ledger.db.execute('SELECT count(*) FROM local_peer_links').fetchone()[0]==0
    finally:
        runtime.close();shared.close()


def test_peer_admission_and_link_commit_hold_close_lock_until_complete(tmp_path,monkeypatch):
    from threading import Thread
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    shared=SharedTaskLedger(tmp_path/'shared.db')
    runtime=Runtime(CODEX_EP,tmp_path/'runtime',Engine(),Sender(),natural_collab=True,shared_ledger=shared)
    row,args=peer_assignment(shared)
    entered,release,link_entered,link_release,close_started,close_done=[Event() for _ in range(6)]
    outcome={};original_ack=shared.acknowledge
    original_link=runtime.ledger.record_peer_link
    def gated_link(*args,**kwargs):
        link_entered.set();assert link_release.wait(2)
        return original_link(*args,**kwargs)
    monkeypatch.setattr(runtime.ledger,'record_peer_link',gated_link)
    def gated_ack(*args,**kwargs):
        entered.set();assert release.wait(2)
        return original_ack(*args,**kwargs)
    monkeypatch.setattr(shared,'acknowledge',gated_ack)
    def admit():
        try:outcome['task']=runtime.run_peer_natural(**args)
        except Exception as exc:outcome['admit_error']=exc
    def close():
        close_started.set()
        try:runtime.close()
        except Exception as exc:outcome['close_error']=exc
        finally:close_done.set()
    admission=Thread(target=admit);closer=Thread(target=close)
    try:
        admission.start();assert entered.wait(1)
        # Real lock state before the first shared mutation proves close cannot
        # slip between runtime admission checking and durable local linkage.
        acquired=runtime._tick_lock.acquire(blocking=False)
        if acquired:runtime._tick_lock.release()
        assert not acquired
        release.set();assert link_entered.wait(1)
        acquired=runtime._tick_lock.acquire(blocking=False)
        if acquired:runtime._tick_lock.release()
        assert not acquired
        closer.start();assert close_started.wait(1)
        assert not close_done.is_set()
        link_release.set();admission.join(2);closer.join(2)
        assert not admission.is_alive() and not closer.is_alive()
        assert 'admit_error' not in outcome and 'close_error' not in outcome
        with Ledger(tmp_path/'runtime'/'ledger.sqlite3') as ledger:
            assert ledger.job(outcome['task'])['state']=='pending'
            assert ledger.peer_link(outcome['task'])['shared_task_id']==row['task_id']
            assert ledger.peer_link(outcome['task'])['root_id']=='peer-root'
        assert shared.get(row['task_id'])['status']=='running'
    finally:
        release.set();link_release.set();admission.join(2)
        if closer.ident is not None:closer.join(2)
        runtime.close();shared.close()


def test_close_winning_lock_rejects_peer_without_shared_or_local_mutation(tmp_path,monkeypatch):
    from threading import Thread
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    shared=SharedTaskLedger(tmp_path/'shared.db');engine=Engine()
    runtime=Runtime(CODEX_EP,tmp_path/'runtime',engine,Sender(),natural_collab=True,shared_ledger=shared)
    row,args=peer_assignment(shared);before=shared.get(row['task_id'])
    close_entered,release,admit_started=Event(),Event(),Event();outcome={}
    def held_close():close_entered.set();assert release.wait(2)
    monkeypatch.setattr(engine,'close',held_close)
    def admit():
        admit_started.set()
        try:outcome['task']=runtime.run_peer_natural(**args)
        except Exception as exc:outcome['error']=exc
    closer=Thread(target=runtime.close);admission=Thread(target=admit)
    try:
        closer.start();assert close_entered.wait(1)
        admission.start();assert admit_started.wait(1)
        assert shared.get(row['task_id'])==before
        assert runtime.ledger.jobs()==[]
        release.set();closer.join(2);admission.join(2)
        assert isinstance(outcome.get('error'),RuntimeError)
        assert 'closed' in str(outcome['error'])
        assert shared.get(row['task_id'])==before
        with Ledger(tmp_path/'runtime'/'ledger.sqlite3') as ledger:
            assert ledger.jobs()==[]
            assert ledger.db.execute('SELECT count(*) FROM local_peer_links').fetchone()[0]==0
    finally:
        release.set();closer.join(2)
        if admission.ident is not None:admission.join(2)
        runtime.close();shared.close()


def test_terminal_shared_assignment_remains_rejected_without_local_job_or_link(tmp_path):
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    with SharedTaskLedger(tmp_path/'shared.db') as shared:
        row,args=peer_assignment(shared);assert shared.cancel(row['task_id'])
        before=shared.get(row['task_id'])
        with Runtime(CODEX_EP,tmp_path/'runtime',Engine(),Sender(),natural_collab=True,shared_ledger=shared) as runtime:
            assert runtime.run_peer_natural(**args) is None
            assert runtime.ledger.jobs()==[]
            assert runtime.ledger.db.execute('SELECT count(*) FROM local_peer_links').fetchone()[0]==0
            assert shared.get(row['task_id'])==before


@pytest.mark.parametrize('trigger_phase',['BEFORE','AFTER'])
def test_peer_persistence_failure_rolls_back_local_admission_and_never_replays_after_reopen(tmp_path,trigger_phase):
    import sqlite3
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    shared=SharedTaskLedger(tmp_path/'shared.db');state=tmp_path/'runtime';replayed=[]
    try:
        row,args=peer_assignment(shared)
        with Runtime(CODEX_EP,state,Engine(),Sender(),natural_collab=True,shared_ledger=shared) as runtime:
            runtime.ledger.db.execute(f"""CREATE TRIGGER refuse_peer_link
                {trigger_phase} INSERT ON local_peer_links
                BEGIN SELECT RAISE(ABORT, 'synthetic local persistence failure'); END""")
            with pytest.raises(sqlite3.IntegrityError,match='synthetic local persistence failure'):
                runtime.run_peer_natural(**args)
            assert runtime._peer_short_tags=={}
            assert runtime._peer_shared_task_ids=={}
            assert runtime.coordinator.parent_shared_tasks=={}
        def run(tools,ctx,prompt):
            replayed.append(prompt)
            return EngineOutput('unexpected replay',[])
        with Runtime(CODEX_EP,state,Engine(run),Sender(),natural_collab=True,shared_ledger=shared) as reopened:
            reopened.tick()
            for future in list(reopened._futures.values()):future.result(timeout=2)
            assert replayed==[]
            assert reopened.ledger.jobs()==[]
            for table in ('roots','root_channels','local_peer_links','receipts'):
                assert reopened.ledger.db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]==0
            assert reopened.ledger.outgoing()==[]
            failed=shared.get(row['task_id'])
            assert failed['status']=='blocked'
            assert failed['waiting_reason']
            assert failed['from_bot']==row['from_bot'] and failed['to_bot']==row['to_bot']
            assert failed['root_id']=='peer-root'
            assert failed['dispatch_message_id']=='peer-mid'
            # Duplicate delivery cannot retry the original prompt after the
            # known local persistence failure; the shared task remains active.
            assert reopened.run_peer_natural(**args) is None
            reopened.tick()
            assert reopened.ledger.jobs()==[] and replayed==[]
    finally:shared.close()


def legacy_peer(runtime, args):
    """The old producer persisted the channel but only cached shared identity."""
    return runtime.run_local(args['prompt'], requester=args['peer_open_id'],
        message_id=args['message_id'], chat_id=args['chat_id'], chat_type='group',
        thread_key=f"peer:{args['chat_id']}:{args['peer_alias']}", reset_session=True)


@pytest.mark.parametrize('upstream', ['deadline', 'cancelled'])
def test_legacy_peer_reopen_cannot_run_after_original_upstream_ended(tmp_path, upstream):
    import time
    from collab_probe.shared_ledger import SharedTaskLedger
    from collab_probe.task_lifecycle import BusinessDeadline
    from test_natural_collab import CODEX_EP
    CODEX_EP = replace(CODEX_EP, bindings={**CODEX_EP.bindings, 'hermes': 'ou_h_in_codex'},
        app_bindings={**CODEX_EP.app_bindings, 'hermes': 'cli_h'})
    shared = SharedTaskLedger(tmp_path/'shared.db')
    sender, prompts = Sender(), []
    def work(tools, ctx, prompt):
        prompts.append(prompt)
        tools.call('collab_dispatch', {'tasks': [{'agent': 'hermes', 'body': 'child'}]}, ctx)
        return EngineOutput('', [])
    try:
        row, args = peer_assignment(shared)
        assert shared.acknowledge(row['task_id'])
        assert shared.mark_running(row['task_id'])
        with Runtime(CODEX_EP, tmp_path/'worker', Engine(), sender, natural_collab=True, shared_ledger=shared) as old:
            task = legacy_peer(old, args)
            assert old.ledger.peer_link(task) is None
        if upstream == 'deadline':
            assert shared.set_business_deadline(row['task_id'], BusinessDeadline(time.time()-1, 'cli_owner', 'ou_owner', 'om_explicit_deadline'))
        else:
            assert shared.cancel(row['task_id'])
        with Runtime(CODEX_EP, tmp_path/'worker', Engine(work), sender, natural_collab=True, shared_ledger=shared) as reopened:
            reopened.tick()
            settle(reopened, lambda: reopened.ledger.job(task)['state'] in {'blocked', 'waiting'})
            assert reopened.ledger.job(task)['state'] == 'blocked'
            assert reopened.ledger.db.execute('SELECT reason FROM peer_reconciliations WHERE task=?', (task,)).fetchone()
            assert reopened.ledger.task_batches(task) == []
            assert len(shared.db.execute('SELECT * FROM shared_tasks').fetchall()) == 1
            assert prompts == []
            assert sender.sent == []
            assert reopened.ledger.db.execute('SELECT count(*) FROM receipts').fetchone()[0] == 1
    finally:
        shared.close()


@pytest.mark.parametrize('tool,args', [
    ('collab_dispatch', {'tasks': [{'agent': 'hermes', 'body': 'child'}]}),
    ('collab_results', {'generation': 1}), ('collab_report', {'body': 'legacy final'}),
])
def test_legacy_peer_direct_tools_require_attribution_before_work(tmp_path, tool, args):
    from collab_probe.ledger import LedgerError
    from collab_probe.task_tools import TaskContext
    from test_natural_collab import CODEX_EP, AGY_EP
    with Runtime(CODEX_EP, tmp_path, Engine(), Sender(), natural_collab=True) as runtime:
        task = legacy_peer(runtime, dict(prompt='old peer', peer_open_id=CODEX_EP.bindings[AGY_EP.agent],
            message_id='old-mid', chat_id=CODEX_EP.chat_id, peer_alias=AGY_EP.agent))
        # An actual pre-migration bound attempt, with no persisted peer link.
        runtime.ledger.db.execute("INSERT INTO executions(task,attempt,state) VALUES (?,?,'bound')", (task, 'old-attempt'))
        runtime.ledger.db.execute("UPDATE jobs SET state='bound',session='old-session' WHERE task=?", (task,))
        ctx = TaskContext(task, 'old-session', CODEX_EP.agent, task)
        with pytest.raises(LedgerError, match='peer attribution'):
            runtime.tools.call(tool, args, ctx)
        assert runtime.ledger.job(task)['state'] == 'blocked'
        assert runtime.ledger.task_batches(task) == []
        assert runtime.ledger.outgoing() == []
        assert runtime.ledger.db.execute('SELECT reason FROM peer_reconciliations WHERE task=?', (task,)).fetchone()


def test_legacy_peer_queued_publications_preserve_terminal_history_and_receipts(tmp_path):
    from collab_probe.transport import Outgoing
    from collab_probe.protocol import Envelope
    from test_natural_collab import CODEX_EP, AGY_EP
    sender = Sender()
    with Runtime(CODEX_EP, tmp_path, Engine(), sender, natural_collab=True) as old:
        task = legacy_peer(old, dict(prompt='old peer', peer_open_id=CODEX_EP.bindings[AGY_EP.agent],
            message_id='old-mid', chat_id=CODEX_EP.chat_id, peer_alias=AGY_EP.agent))
        old.ledger.db.execute("INSERT INTO executions(task,attempt,state,final_response,history) VALUES (?,?,'completed',?,?)",
            (task, 'old-attempt', 'actual historical final', '[{"body":"actual history"}]'))
        old.ledger.db.execute("UPDATE jobs SET state='bound',session='old-session' WHERE task=?", (task,))
        request = Outgoing(CODEX_EP.app_id, CODEX_EP.chat_id, CODEX_EP.bindings[AGY_EP.agent], 'legacy-root', '{}')
        old.ledger.complete_root(task, request)
        env = Envelope('legacy-dispatch', 'old-child', task, task, 'dispatch', CODEX_EP.agent, 'hermes', CODEX_EP.agent, 'queued child')
        old.ledger._queue(env, request)
        execution, root, receipts = old.ledger.execution(task), old.ledger.root(task), old.ledger.db.execute('SELECT * FROM receipts').fetchall()
        # Historical unknown/sent facts must not be converted to pending/retried.
        old.ledger.db.execute("INSERT INTO sends VALUES (?,?,?,?,?)", ('historic-unknown', json.dumps(replace(env, event_id='historic-unknown').__dict__), json.dumps(request.__dict__), 'unknown', None))
    with Runtime(CODEX_EP, tmp_path, Engine(), sender, natural_collab=True) as reopened:
        reopened.tick()
        assert sender.sent == []
        reopened._finish(task)
        assert reopened.ledger.execution(task) == execution
        assert reopened.ledger.job(task)['state'] == 'completed'
        assert reopened.ledger.root(task) == root
        assert [tuple(r) for r in reopened.ledger.db.execute('SELECT * FROM receipts')] == [tuple(r) for r in receipts]
        assert [o['state'] for o in reopened.ledger.outgoing()] == ['pending', 'unknown']
        assert reopened.ledger.db.execute('SELECT reason FROM peer_reconciliations WHERE task=?', (task,)).fetchone()


def test_modern_linked_external_peer_and_independent_root_remain_executable(tmp_path):
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    shared = SharedTaskLedger(tmp_path/'shared.db')
    try:
        row, args = peer_assignment(shared)
        with Runtime(CODEX_EP, tmp_path/'worker', Engine(), Sender(), natural_collab=True, shared_ledger=shared) as runtime:
            linked = runtime.run_peer_natural(**args)
            settle(runtime, lambda: runtime.ledger.job(linked)['state'] == 'completed')
            external = runtime.run_peer_natural(**dict(args, message_id='external-mid', prompt='任务ABCD external'))
            settle(runtime, lambda: runtime.ledger.job(external)['state'] == 'completed')
            human = runtime.run_local('independent', requester='ou_human', message_id='human-mid', chat_id=CODEX_EP.chat_id, thread_key='human')
            settle(runtime, lambda: runtime.ledger.job(human)['state'] == 'completed')
            assert runtime.ledger.peer_link(external)['shared_task_id'] is None
            assert runtime.ledger.peer_link(human) is None
            assert runtime.ledger.db.execute('SELECT count(*) FROM peer_reconciliations').fetchone()[0] == 0
    finally:
        shared.close()


class NativeContinuityEngine(Engine):
    """Local native fixture: report the actual chosen session before any work."""
    deferred_native_session = True

    def __init__(self, before_callback=None, release_callback=None):
        super().__init__()
        self.continuations, self.sessions, self.calls, self.restored = {}, {}, [], []
        self.before_callback, self.release_callback = before_callback, release_callback

    def set_continuation(self, task, owner, session):
        self.continuations[task] = (owner, session)

    def session_owner_task(self, task):
        return self.continuations.get(task, (task, None))[0]

    def engine_session_id(self, task):
        return self.sessions.get(task)

    def prepare(self, task, attempt):
        if task in self.continuations and self.before_callback is not None and not self.before_callback.is_set():
            self.before_callback.set()
            assert self.release_callback.wait(15)
        return 'host-' + task

    def run(self, ctx, prompt):
        sid = self.continuations.get(ctx.task, (None, 'native-' + ctx.task))[1]
        self.sessions[ctx.task] = sid
        self.session_started(ctx.task, sid)
        self.calls.append((ctx.task, prompt, sid, self.session_owner_task(ctx.task)))
        if prompt == 'B waits':
            self.tools.call('collab_dispatch', {'tasks': [{'agent': 'hermes', 'body': 'actual dependency'}]}, ctx)
            return EngineOutput('', [{'body': 'B history'}])
        return EngineOutput('actual ' + prompt, [])

    def restore_wait(self, ctx, sid):
        channel = self.tools.ledger.root_channel(ctx.task)
        self.continuations[ctx.task] = (channel['parent_session_task'], sid)
        self.sessions[ctx.task] = sid
        self.restored.append((ctx.task, sid, channel['parent_session_task']))

    def resume(self, ctx, history, notice):
        self.session_started(ctx.task, self.sessions[ctx.task])
        return super().resume(ctx, history, notice)


@pytest.mark.parametrize('reply', [False, True])
@pytest.mark.parametrize('restart', [False, True])
def test_completed_directory_owner_does_not_release_waiting_native_holder(tmp_path, reply, restart):
    state = tmp_path/'runtime'
    engine, sender = NativeContinuityEngine(), Sender()
    runtime = Runtime(C, state, engine, sender)
    try:
        owner = runtime.run_local('A completes', message_id='A-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(owner)['state'] == 'completed')
        holder = runtime.run_local('B waits', message_id='B-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(holder)['state'] == 'waiting')
        original_sid = runtime.ledger.execution_session(owner)['native_session']
        assert runtime.ledger.execution_session(holder)['native_session'] == original_sid
        assert runtime.ledger.root_channel(holder)['parent_session_task'] == owner
        checkpoint = runtime.ledger.peer_wait(holder)
        child = runtime.ledger.outgoing()[0]['envelope']
        if restart:
            runtime.close()
            engine = NativeContinuityEngine()
            runtime = Runtime(C, state, engine, sender)
        contender = runtime.run_local('C independent', message_id='C-mid', parent_message_id='B-mid' if reply else None,
            chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(contender)['state'] == 'completed')
        assert runtime.ledger.execution_session(contender)['native_session'] != original_sid
        assert runtime.ledger.root_channel(contender)['parent_session_task'] == contender
        assert runtime.ledger.peer_wait(holder) == checkpoint
        assert runtime.ledger.execution_session(holder)['native_session'] == original_sid
        assert runtime.ledger.root_channel(holder)['parent_session_task'] == owner
        result = replace(child, event_id='actual-B-result', kind='result', from_agent='hermes', to_agent='codex', body='B actual result')
        runtime.ingest(raw(C, result)); runtime.ingest(raw(C, result))
        settle(runtime, lambda: runtime.ledger.job(holder)['state'] == 'completed')
        runtime.tick()
        assert engine.resumed == ['host-' + holder]
        assert engine.restored == [(holder, original_sid, owner)]
        assert runtime.ledger.execution(holder)['final_response'] == '汇总:B actual result'
        assert runtime.ledger.batch(holder, 1)['state'] == 'delivered'
        assert runtime.ledger.peer_wait(holder)['state'] == 'claimed'
        assert not runtime.ledger.claim_job_resume(holder)
    finally:
        runtime.close()


@pytest.mark.parametrize('held_state', ['blocked', 'unknown'])
def test_nonterminal_native_holder_stays_protective_across_restart(tmp_path, held_state):
    state = tmp_path/'runtime'
    with Runtime(C, state, NativeContinuityEngine(), Sender()) as runtime:
        owner = runtime.run_local('A completes', message_id='A-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(owner)['state'] == 'completed')
        holder = runtime.run_local('B waits', message_id='B-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(holder)['state'] == 'waiting')
        sid = runtime.ledger.execution_session(holder)['native_session']
        if held_state == 'blocked':
            runtime.ledger.block_execution(holder, runtime.ledger.execution(holder)['attempt'], 'native boundary unknown')
        else:
            runtime.ledger.db.execute("UPDATE executions SET state='unknown' WHERE task=?", (holder,))
            runtime.ledger.db.execute("UPDATE jobs SET state='unknown' WHERE task=?", (holder,))
        checkpoint = runtime.ledger.peer_wait(holder)
    with Runtime(C, state, NativeContinuityEngine(), Sender()) as runtime:
        contender = runtime.run_local('C independent', message_id='C-mid', parent_message_id='B-mid', chat_id=C.chat_id, thread_key='other')
        settle(runtime, lambda: runtime.ledger.job(contender)['state'] == 'completed')
        assert runtime.ledger.execution_session(contender)['native_session'] != sid
        assert runtime.ledger.execution(holder)['state'] == held_state
        assert runtime.ledger.peer_wait(holder) == checkpoint


def test_native_continuation_claim_is_held_before_session_started(tmp_path):
    entered, release = Event(), Event()
    engine = NativeContinuityEngine()
    with Runtime(C, tmp_path, engine, Sender()) as runtime:
        owner = runtime.run_local('A completes', message_id='A-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(owner)['state'] == 'completed')
        original_sid = runtime.ledger.execution_session(owner)['native_session']
        engine.before_callback, engine.release_callback = entered, release
        holder = runtime.run_local('B waits', message_id='B-mid', parent_message_id='A-mid', chat_id=C.chat_id, thread_key='B-thread')
        runtime.tick()
        try:
            assert entered.wait(5)
            assert runtime.ledger.execution(holder)['state'] == 'starting'
            assert runtime.ledger.execution_session(holder) is None
            contender = runtime.run_local('C independent', message_id='C-mid', parent_message_id='A-mid', chat_id=C.chat_id, thread_key='C-thread')
            settle(runtime, lambda: runtime.ledger.job(contender)['state'] == 'completed')
            assert runtime.ledger.execution_session(contender)['native_session'] != original_sid
            claim = runtime.ledger.native_session_claim(original_sid)
            assert (claim['task'], claim['attempt'], claim['directory_owner'], claim['confirmed']) == (
                holder, runtime.ledger.execution(holder)['attempt'], owner, 0)
        finally:
            release.set()
        settle(runtime, lambda: runtime.ledger.job(holder)['state'] == 'waiting')
        assert runtime.ledger.native_session_claim(original_sid)['confirmed'] == 1
        assert runtime.ledger.execution_session(holder)['native_session'] == original_sid


def test_completed_native_holder_allows_legitimate_later_continuation(tmp_path):
    engine = NativeContinuityEngine()
    with Runtime(C, tmp_path, engine, Sender()) as runtime:
        tasks = []
        for name in ['A completes', 'B completes', 'C completes']:
            task = runtime.run_local(name, message_id=name, chat_id=C.chat_id, thread_key='conversation')
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'completed')
            tasks.append(task)
        assert len({runtime.ledger.execution_session(task)['native_session'] for task in tasks}) == 1
        assert all(runtime.ledger.root_channel(task)['parent_session_task'] == tasks[0] for task in tasks)
        claim = runtime.ledger.native_session_claim(runtime.ledger.execution_session(tasks[0])['native_session'])
        assert claim['task'] == tasks[-1]
        assert claim['directory_owner'] == tasks[0]


@pytest.mark.parametrize('state', ['waiting', 'blocked', 'unknown'])
def test_legacy_peer_unfinished_attempt_and_checkpoint_are_quarantined(tmp_path, state):
    from test_natural_collab import CODEX_EP, AGY_EP
    with Runtime(CODEX_EP, tmp_path, Engine(), Sender(), natural_collab=True) as old:
        task = legacy_peer(old, dict(prompt='legacy work', peer_open_id=CODEX_EP.bindings[AGY_EP.agent],
            message_id='legacy-mid', chat_id=CODEX_EP.chat_id, peer_alias=AGY_EP.agent))
        old.ledger.db.execute('INSERT INTO executions(task,attempt,state,history) VALUES (?,?,?,?)', (task, 'original-attempt', state, '[{"body":"history"}]'))
        old.ledger.db.execute('UPDATE jobs SET state=?,session=? WHERE task=?', (state, 'original-host', task))
        old.ledger.db.execute("INSERT INTO peer_waits VALUES (?,?,?,?,'waiting')", (task, 1, 'original-attempt', 'original-host'))
        checkpoint = old.ledger.peer_wait(task)
    engine, sender = Engine(), Sender()
    with Runtime(CODEX_EP, tmp_path, engine, sender, natural_collab=True) as runtime:
        runtime.tick()
        assert runtime.ledger.execution(task)['state'] == 'blocked'
        assert runtime.ledger.execution(task)['attempt'] == 'original-attempt'
        assert runtime.ledger.execution(task)['history'] == [{'body': 'history'}]
        assert runtime.ledger.peer_wait(task) == checkpoint
        assert not runtime.ledger.claim_job_resume(task)
        assert engine.resumed == []
        assert sender.sent == []


@pytest.mark.parametrize('field,value', [('source_message_id', 'wrong-mid'), ('chat_id', 'wrong-chat'),
    ('peer_alias', 'wrong-peer'), ('source_app_id', None), ('root_id', None)])
def test_peer_link_inconsistent_with_persisted_channel_cannot_run(tmp_path, field, value):
    from collab_probe.shared_ledger import SharedTaskLedger
    from test_natural_collab import CODEX_EP
    shared = SharedTaskLedger(tmp_path/'shared.db')
    try:
        row, args = peer_assignment(shared)
        with Runtime(CODEX_EP, tmp_path/'worker', Engine(), Sender(), natural_collab=True, shared_ledger=shared) as runtime:
            task = runtime.run_peer_natural(**args)
            # A persisted inconsistent record cannot be repaired by current maps.
            runtime.ledger.db.execute(f'UPDATE local_peer_links SET {field}=? WHERE task=?', (value, task))
            runtime.tick()
            assert runtime.ledger.job(task)['state'] == 'blocked'
            assert runtime.ledger.db.execute('SELECT reason FROM peer_reconciliations WHERE task=?', (task,)).fetchone()[0] == 'inconsistent_persistent_peer_link'
            assert runtime.ledger.task_batches(task) == []
    finally:
        shared.close()


@pytest.mark.parametrize('state', ['blocked', 'unknown'])
def test_failed_pre_callback_native_reservation_remains_protective_on_reopen(tmp_path, state):
    class FailedPrepare(NativeContinuityEngine):
        def prepare(self, task, attempt):
            if task in self.continuations:
                raise RuntimeError('native resume outcome unknown')
            return super().prepare(task, attempt)
    engine = FailedPrepare()
    with Runtime(C, tmp_path, engine, Sender()) as runtime:
        owner = runtime.run_local('A completes', message_id='A-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(owner)['state'] == 'completed')
        sid = runtime.ledger.execution_session(owner)['native_session']
        holder = runtime.run_local('B waits', message_id='B-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(holder)['state'] == 'blocked')
        assert runtime.ledger.execution_session(holder) is None
        claim = runtime.ledger.native_session_claim(sid)
        assert (claim['task'], claim['confirmed']) == (holder, 0)
        if state == 'unknown':
            runtime.ledger.db.execute("UPDATE executions SET state='unknown' WHERE task=?", (holder,))
            runtime.ledger.db.execute("UPDATE jobs SET state='unknown' WHERE task=?", (holder,))
    with Runtime(C, tmp_path, NativeContinuityEngine(), Sender()) as runtime:
        contender = runtime.run_local('C independent', message_id='C-mid', parent_message_id='A-mid', chat_id=C.chat_id, thread_key='other')
        settle(runtime, lambda: runtime.ledger.job(contender)['state'] == 'completed')
        assert runtime.ledger.execution_session(contender)['native_session'] != sid
        assert runtime.ledger.native_session_claim(sid) == claim
        assert runtime.ledger.execution(holder)['state'] == state


def test_old_actual_session_binding_protects_wait_without_new_claim_table(tmp_path):
    import sqlite3
    with Runtime(C, tmp_path, NativeContinuityEngine(), Sender()) as old:
        owner = old.run_local('A completes', message_id='A-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(old, lambda: old.ledger.job(owner)['state'] == 'completed')
        holder = old.run_local('B waits', message_id='B-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(old, lambda: old.ledger.job(holder)['state'] == 'waiting')
        original_binding = old.ledger.execution_session(holder)
        child = old.ledger.outgoing()[0]['envelope']
    # Simulate the old schema: the durable actual binding existed before claims.
    with sqlite3.connect(tmp_path/'ledger.sqlite3') as db:
        db.execute('DROP TABLE native_session_claims')
    engine = NativeContinuityEngine()
    with Runtime(C, tmp_path, engine, Sender()) as runtime:
        assert runtime.ledger.native_session_claim(original_binding['native_session']) is None
        contender = runtime.run_local('C independent', message_id='C-mid', parent_message_id='B-mid', chat_id=C.chat_id, thread_key='other')
        settle(runtime, lambda: runtime.ledger.job(contender)['state'] == 'completed')
        assert runtime.ledger.execution_session(contender)['native_session'] != original_binding['native_session']
        assert runtime.ledger.execution_session(holder) == original_binding
        runtime.ingest(raw(C, replace(child, event_id='actual-result', kind='result', from_agent='hermes', to_agent='codex', body='migration actual')))
        settle(runtime, lambda: runtime.ledger.job(holder)['state'] == 'completed')
        claim = runtime.ledger.native_session_claim(original_binding['native_session'])
        assert (claim['task'], claim['attempt'], claim['directory_owner'], claim['confirmed']) == (holder, original_binding['attempt'], owner, 1)
        assert engine.resumed == ['host-' + holder]


def test_native_session_reservation_two_connections_have_one_exact_winner(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    with Runtime(C, tmp_path, NativeContinuityEngine(), Sender()) as runtime:
        owner = runtime.run_local('A completes', message_id='A-mid', chat_id=C.chat_id, thread_key='conversation')
        settle(runtime, lambda: runtime.ledger.job(owner)['state'] == 'completed')
        sid = runtime.ledger.execution_session(owner)['native_session']
        tasks = [runtime.run_local('independent', message_id=f'candidate-{i}') for i in range(2)]
        for task in tasks:
            assert runtime.ledger.claim_job(task, 'attempt-' + task)
        with Ledger(tmp_path/'ledger.sqlite3') as other:
            barrier = Barrier(2)
            def reserve(db, task):
                barrier.wait(timeout=2)
                return db.claim_native_session(task, 'attempt-' + task, sid, session_task=owner)
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(reserve, db, task) for db, task in zip([runtime.ledger, other], tasks)]
                results = [future.result(timeout=3) for future in futures]
            assert sum(results) == 1
            winner = tasks[results.index(True)]
            claim = runtime.ledger.native_session_claim(sid)
            assert (claim['task'], claim['attempt'], claim['directory_owner']) == (winner, 'attempt-' + winner, owner)
            assert runtime.ledger.claim_native_session(winner, 'attempt-' + winner, sid, session_task=owner)
            assert not other.claim_native_session(winner, 'foreign-attempt', sid, session_task=owner)
            assert not other.claim_native_session(winner, 'attempt-' + winner, sid, session_task='foreign-owner')
            assert runtime.ledger.native_session_claim(sid) == claim


def test_unverified_codex_sdk_is_blocked_without_old_conversation_reservation(tmp_path):
    from types import SimpleNamespace
    from collab_probe.codex_engine import CodexEngine
    class FreshSdk(CodexEngine):
        def __init__(self):
            super().__init__(tmp_path/'codex', tmp_path/'empty-home')
            self.started, self.ran = [], []
        def _client(self, task, *, fresh):
            engine = self
            class LocalClient:
                def thread_start(self, params):
                    sid = 'fresh-native-' + str(len(engine.started) + 1)
                    engine.started.append(sid)
                    return SimpleNamespace(thread=SimpleNamespace(id=sid))
            return LocalClient()
        def bind(self, context):
            pass
        def _turn(self, context, prompt):
            self.ran.append((context.task, prompt, self.session_owner_task(context.task)))
            return EngineOutput('actual ' + prompt, [])
    engine = FreshSdk()
    with Runtime(C, tmp_path/'runtime', engine, Sender()) as runtime:
        tasks = []
        for name in ['A', 'B']:
            task = runtime.run_local(name, message_id=name, chat_id=C.chat_id, thread_key='conversation')
            settle(runtime, lambda: runtime.ledger.job(task)['state'] in {'completed', 'blocked'})
            assert runtime.ledger.job(task)['state'] == 'blocked'
            assert runtime.ledger.db.execute('SELECT reason FROM execution_blocks WHERE task=?', (task,)).fetchone()[0] == 'native_writer_unverified'
            assert engine.session_owner_task(task) == task
            assert runtime.ledger.execution_session(task) is None
            assert runtime.ledger.execution(task)['final_response'] is None
            tasks.append(task)
        assert engine.started == [] and engine.ran == []
        assert runtime.ledger.db.execute('SELECT count(*) FROM native_session_claims').fetchone()[0] == 0
