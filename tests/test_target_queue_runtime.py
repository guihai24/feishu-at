"""Actual Runtime/RPC/SQLite enrollment, dispatch and crash boundaries."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from dataclasses import replace
from threading import Event

import pytest

from collab_probe.runtime import Runtime, EngineOutput
from collab_probe.root_ingress import RootIngress
from collab_probe.task_tools import TaskContext
from collab_probe.tool_rpc import rpc_call
from collab_probe.shared_ledger import SharedTaskLedger
from test_runtime import Engine, Sender, settle
from test_natural_collab import AGY_EP, CODEX_EP, _bot_post_event


@pytest.fixture
def tmp_path():
    with TemporaryDirectory(prefix='tq-',dir='/private/tmp' if Path('/private/tmp').is_dir() else '/tmp') as directory:
        yield Path(directory)


class QueueEngine(Engine):
    def __init__(self, *, bounded=False):
        super().__init__()
        self.dispatches={}
        self.bounded=bounded
        self.in_wait=Event()
    def run(self,context,prompt):
        if prompt=='independent': return EngineOutput('本机真实结果',[])
        result=rpc_call(self.rpc.path,self.rpc.issue(context),'collab_dispatch',
            {'tasks':[{'agent':'codex','body':prompt}]})
        self.dispatches[context.task]=result
        if self.bounded:
            self.in_wait.set()
            self.tools.call('collab_results',{'generation':result['generation'],'wait_seconds':.3},context)
        return EngineOutput('waiting',[])


def reply(runtime, child, mid, body='真实结果'):
    content=json.dumps({'zh_cn':{'title':'','content':[[{'tag':'text','text':'结果： '+body+' 任务'+child['short_task_id']}]]}})
    return RootIngress(runtime,{'ou_user'}).ingest(_bot_post_event(
        runtime.endpoint.app_id,mid,runtime.endpoint.bindings['codex'],runtime.endpoint.bindings[runtime.endpoint.agent],
        content,parent_id=runtime.shared_ledger.get(child['short_task_id'])['dispatch_message_id']))


def dispatch_requests(sender):
    return [r for r in sender.sent if r.mention_id==AGY_EP.bindings['codex']]


def test_rpc_busy_target_queue_releases_local_permit_and_real_results_resume_once(tmp_path):
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc()
        first=rt.run_local('first',requester='ou_user',message_id='om_root1')
        settle(rt,lambda:len(dispatch_requests(sender))==1 and rt.ledger.execution(first)['state']=='waiting' and (first not in rt._futures or rt._futures[first].done()))
        second=rt.run_local('second',requester='ou_user',message_id='om_root2')
        settle(rt,lambda:second in engine.dispatches and rt.ledger.execution(second)['state']=='waiting' and (second not in rt._futures or rt._futures[second].done()))
        child=engine.dispatches[second]['children'][0]
        assert child['state']=='queued'
        assert rt.ledger.outgoing()[1]['state']=='queued'
        assert rt.ledger.db.execute('SELECT child FROM children WHERE parent=? AND generation=1',(second,)).fetchone()['child']==child['task_id']
        assert rt.ledger.task_link(second).source_message_id=='om_root2'
        assert rt.shared_ledger.get(child['short_task_id'])['status']=='queued'
        assert rt.shared_ledger.lease(child['short_task_id']) is None
        assert rt.run_permits.snapshot()['active']==0
        third=rt.run_local('independent',requester='ou_user',message_id='om_root3')
        settle(rt,lambda:rt.ledger.job(third)['state']=='completed')
        assert rt.ledger.execution(third)['final_response']=='本机真实结果'
        assert len(dispatch_requests(sender))==1
        first_child=engine.dispatches[first]['children'][0]
        assert reply(rt,first_child,'om_reply1')=='consumed'
        settle(rt,lambda:len(dispatch_requests(sender))==2 and rt.ledger.job(first)['state']=='completed')
        assert dispatch_requests(sender)[1].uuid==rt.ledger.outgoing()[1]['request'].uuid
        assert reply(rt,child,'om_reply2')=='consumed'
        settle(rt,lambda:rt.ledger.job(second)['state']=='completed')
        reply(rt,child,'om_reply2')
        rt.tick();rt.tick()
        assert len(dispatch_requests(sender))==2
        assert len(engine.resumed)==2
        assert rt.run_permits.snapshot()['active']<=4


def test_actual_bounded_wait_dispatch_uses_host_generation_zero_and_batch_one(tmp_path):
    engine,sender=QueueEngine(bounded=True),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc(); root=rt.run_local('bounded')
        rt.tick();assert engine.in_wait.wait(2)
        assert rt.ledger.execution(root)['state']=='bound'
        assert rt._permits[root].generation==0
        rt.tick()
        assert len(dispatch_requests(sender))==1
        assert rt.ledger.dispatch_enrollment(engine.dispatches[root]['children'][0]['task_id'])['generation']==1
        settle(rt,lambda:rt.ledger.execution(root)['state']=='waiting')


def test_unknown_send_quarantines_target_without_retry_on_restart(tmp_path):
    class UnknownSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():
                self.sent.append(request)
                raise OSError('network outcome unknown')
    sender,engine=UnknownSender(),QueueEngine()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc();root=rt.run_local('first')
        settle(rt,lambda:root in engine.dispatches and bool(sender.sent))
        rt.tick()
        child=engine.dispatches[root]['children'][0]
        assert rt.shared_ledger.lease(child['short_task_id'])['state']=='unknown'
    with Runtime(AGY_EP,tmp_path/'a',QueueEngine(),sender,natural_collab=True) as reopened:
        reopened.start_rpc();second=reopened.run_local('second')
        settle(reopened,lambda:reopened.ledger.execution(second)['state']=='waiting')
        reopened.tick();reopened.tick()
        assert len(sender.sent)==1


def test_shared_prepared_local_rollback_and_committed_local_unmarked_reconciliation(tmp_path,monkeypatch):
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc()
        original=rt.shared_ledger.mark_enrolled
        monkeypatch.setattr(rt.shared_ledger,'mark_enrolled',lambda *a,**kw:False)
        root=rt.run_local('first')
        settle(rt,lambda:root in engine.dispatches and rt.ledger.execution(root)['state']=='waiting')
        child=engine.dispatches[root]['children'][0]
        assert rt.ledger.dispatch_enrollment(child['task_id'])['state']=='prepared'
        assert sender.sent==[]
        monkeypatch.setattr(rt.shared_ledger,'mark_enrolled',original)
        assert rt.target_queue.reconcile_enrollments()==(child['task_id'],)
        rt.tick();assert len(dispatch_requests(sender))==1


def test_shared_mark_exception_keeps_committed_batch_waiting_then_recovers(tmp_path,monkeypatch):
    import sqlite3
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc();original=rt.shared_ledger.mark_enrolled
        def busy(*a,**kw): raise sqlite3.OperationalError('fixture shared busy')
        monkeypatch.setattr(rt.shared_ledger,'mark_enrolled',busy)
        root=rt.run_local('first')
        # Call the real scheduler once, avoid a failing sweep concealing engine state.
        rt._tick();rt._futures[root].result(timeout=2)
        assert rt.ledger.job(root)['state']=='waiting'
        assert root in engine.dispatches
        assert sender.sent==[]
        monkeypatch.setattr(rt.shared_ledger,'mark_enrolled',original)
        rt.tick();assert len(dispatch_requests(sender))==1


def test_real_local_receipt_shared_bind_failure_recovers_without_resend(tmp_path,monkeypatch):
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc();original=rt.shared_ledger.finish_dispatch_send
        monkeypatch.setattr(rt.shared_ledger,'finish_dispatch_send',lambda *a,**kw:False)
        root=rt.run_local('first')
        settle(rt,lambda:bool(sender.sent))
        child=engine.dispatches[root]['children'][0]
        assert rt.ledger.outgoing()[0]['state']=='sent'
        assert rt.shared_ledger.lease(child['short_task_id'])['state']=='sending'
        monkeypatch.setattr(rt.shared_ledger,'finish_dispatch_send',original)
        rt.target_queue.reconcile_enrollments()
        assert rt.shared_ledger.get(child['short_task_id'])['dispatch_message_id']=='om_1'
        rt.tick();assert len(dispatch_requests(sender))==1


def test_local_enrollment_transaction_rollback_revokes_shared_prepared(tmp_path,monkeypatch):
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc()
        def fail(*a,**kw): raise RuntimeError('fixture local rollback')
        monkeypatch.setattr(rt.ledger,'seal',fail)
        root=rt.run_local('first')
        rt.tick();rt._futures[root].result(timeout=2)
        assert rt.ledger.task_batches(root)==[]
        assert rt.ledger.outgoing()==[]
        row=rt.shared_ledger.db.execute('SELECT * FROM shared_tasks').fetchone()
        assert row['status']=='cancelled'
        assert rt.shared_ledger.lease(row['task_id']) is None
        assert sender.sent==[]


def test_resident_cleanup_between_claim_and_first_byte_defers_without_unknown(tmp_path):
    from threading import Thread
    cleanup_entered,allow_cleanup=Event(),Event()
    engine=QueueEngine()
    class CleanupBoundarySender(Sender):
        def send(self,request,*,write_guard=None):
            allow_cleanup.set()
            rt._futures[root].result(timeout=2)
            return super().send(request,write_guard=write_guard)
    sender=CleanupBoundarySender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc();original_cleanup=rt.approval_recovery.wait_for_retained_processes
        def cleanup(task,attempt):
            original_cleanup(task,attempt)
            cleanup_entered.set()
            assert allow_cleanup.wait(2)
        rt.approval_recovery.wait_for_retained_processes=cleanup
        root=rt.run_local('first');rt.tick()
        assert cleanup_entered.wait(2)
        assert rt.ledger.peer_wait(root)['generation']==1
        assert rt._permits[root].generation==0
        try: assert rt.target_queue.dispatch_one() is None
        finally:allow_cleanup.set()
        child=engine.dispatches[root]['children'][0]
        assert sender.sent==[]
        assert rt.ledger.outgoing()[0]['state']=='queued'
        assert rt.shared_ledger.get(child['short_task_id'])['status']=='queued'
        assert rt.shared_ledger.lease(child['short_task_id'])['state']=='revoked'
        assert rt.shared_ledger.stop_requests(target_app_id='cli_codex')==[]
        assert rt.target_queue.dispatch_one()=='om_1'
        assert len(sender.sent)==1


@pytest.mark.parametrize('stage',['queued','acquired'])
def test_owner_cancel_before_dispatch_revokes_unsent_child_without_target_quarantine(tmp_path,stage):
    from root_control_fixtures import A,fixture_queue_permit,fixture_queue_wait
    from test_task_cancellation import human_command
    engine,sender=Engine(),Sender()
    with Runtime(A,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        ingress=RootIngress(rt,{'ou_user'});ingress.ingest(human_command('om_root','协作'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        context=TaskContext(root,'session',A.agent,root)
        permit=fixture_queue_permit(rt,context)
        data=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'queued'}]},context)
        child=data['children'][0]
        fixture_queue_wait(rt,context,data['generation'],permit)
        if stage=='acquired':
            assert rt.shared_ledger.claim_queued(source_app_id=A.app_id,owner_instance=rt.owner_instance,now=rt.target_queue.clock()) is not None
        assert ingress.ingest(human_command('om_stop','/stop 任务'+child['short_task_id']))=='root'
        rt.task_control.reconcile_source_fences();rt.target_queue.reconcile_enrollments()
        assert rt.shared_ledger.get(child['short_task_id'])['status']=='cancelled'
        assert rt.ledger.outgoing()[0]['state']=='cancelled'
        assert rt.target_queue.dispatch_one() is None
        assert sender.sent==[]
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')==[]
        if stage=='acquired':assert rt.shared_ledger.lease(child['short_task_id'])['state']=='revoked'


def test_receipt_bind_recovery_changes_owner_without_resend_or_old_owner_finish(tmp_path,monkeypatch):
    from collab_probe.shared_ledger import DispatchLease
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc();root=rt.run_local('first')
        monkeypatch.setattr(rt.shared_ledger,'finish_dispatch_send',lambda *a,**kw:False)
        settle(rt,lambda:bool(sender.sent))
        child=engine.dispatches[root]['children'][0]
        old=DispatchLease(**json.loads(rt.ledger.dispatch_enrollment(child['task_id'])['lease_json']))
        old_owner=rt.owner_instance
    with Runtime(AGY_EP,tmp_path/'a',QueueEngine(),sender,natural_collab=True) as reopened:
        assert reopened.owner_instance!=old_owner
        lease=reopened.shared_ledger.lease(child['short_task_id'])
        assert lease['state']=='sent' and lease['owner_instance']==reopened.owner_instance
        assert reopened.shared_ledger.get(child['short_task_id'])['dispatch_message_id']=='om_1'
        assert not reopened.shared_ledger.finish_dispatch_send(old,message_id='om_forged')
        reopened.tick();reopened.tick();assert len(dispatch_requests(sender))==1


def test_queue_actual_send_denied_when_shared_start_commit_fails(tmp_path):
    import sqlite3
    from root_control_fixtures import A,fixture_queue_permit,fixture_queue_wait
    from test_task_cancellation import human_command
    with Runtime(A,tmp_path/'a',Engine(),Sender(),natural_collab=True) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_root','协作'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        context=TaskContext(root,'session',A.agent,root);permit=fixture_queue_permit(rt,context)
        data=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'原派单'}]},context)
        child=data['children'][0]
        rt.shared_ledger.db.execute("CREATE TRIGGER reject_queue_start BEFORE UPDATE OF dispatch_write_state ON shared_tasks WHEN NEW.dispatch_write_state='started' BEGIN SELECT RAISE(ABORT,'fixture shared proof failure'); END")
        try:
            with pytest.raises(sqlite3.IntegrityError):rt.target_queue.dispatch_one()
        finally:
            with rt._permit_lock:
                assert rt._permits.pop(root)==permit
                assert rt.run_permits.release(permit)
            assert rt.run_permits.snapshot()['active']==0
        assert rt.sender.sent==[]
        assert rt.shared_ledger.get(child['short_task_id'])['dispatch_write_state']=='not_started'
        assert rt.shared_ledger.lease(child['short_task_id'])['state']=='acquired'
        assert rt.ledger.outgoing()[0]['state']=='queued'
        assert rt.ledger.dispatch_enrollment(child['task_id'])['evidence_code']=='shared_start_proof_failed'
        assert rt.target_queue.dispatch_one() is None


def test_shared_orphan_is_blocked_without_reconstructing_user_task(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as shared:
        row=shared.enqueue_dispatch(root_id='orphan-root',parent_task_id=None,chat_id=AGY_EP.chat_id,
            from_bot=AGY_EP.app_id,to_bot=CODEX_EP.app_id,from_agent=AGY_EP.agent,to_agent=CODEX_EP.agent,
            local_child_id='orphan-child',dispatch_event_id='original-orphan-event')
        with Runtime(AGY_EP,tmp_path/'a',QueueEngine(),Sender(),natural_collab=True,shared_ledger=shared) as rt:
            assert rt.ledger.jobs()==[] and rt.ledger.outgoing()==[]
            enrollment=shared.db.execute('SELECT * FROM shared_dispatch_enrollments WHERE task_id=?',(row['task_id'],)).fetchone()
            assert enrollment['state']=='blocked' and enrollment['evidence_code']=='local_enrollment_missing'
            assert rt.target_queue.dispatch_one() is None
            assert rt.sender.sent==[]


def test_acquired_before_send_restart_retains_lease_without_replaying(tmp_path):
    engine,sender=QueueEngine(),Sender()
    with Runtime(AGY_EP,tmp_path/'a',engine,sender,natural_collab=True) as rt:
        rt.start_rpc();root=rt.run_local('first')
        rt._tick();rt._futures[root].result(timeout=2)
        child=engine.dispatches[root]['children'][0]
        lease=rt.shared_ledger.claim_queued(source_app_id=rt.endpoint.app_id,owner_instance=rt.owner_instance,now=rt.target_queue.clock())
        assert lease.task_id==child['short_task_id'] and sender.sent==[]
    with Runtime(AGY_EP,tmp_path/'a',QueueEngine(),sender,natural_collab=True) as reopened:
        assert reopened.owner_instance!=lease.owner_instance
        reopened.tick();reopened.tick()
        assert reopened.shared_ledger.lease(lease.task_id)['state']=='acquired'
        assert reopened.shared_ledger.lease(lease.task_id)['token']==lease.token
        assert sender.sent==[]


def test_authenticated_human_root_deadline_enroll_tighten_and_foreign_expiry(tmp_path,monkeypatch):
    from root_control_fixtures import A,fixture_queue_permit,fixture_queue_wait
    from test_task_cancellation import human_command
    from collab_probe.task_lifecycle import BusinessDeadline
    import time
    clock=[1000.0];monkeypatch.setattr(time,'time',lambda:clock[0])
    with Runtime(A,tmp_path/'a',Engine(),Sender(),natural_collab=True) as rt:
        ingress=RootIngress(rt,{'ou_user'})
        assert ingress.ingest(human_command('om_deadline_root','协作'))=='root'
        root=rt.ledger.jobs()[0]['task']
        original=BusinessDeadline(2000,A.app_id,'ou_user','om_deadline_root')
        assert rt.record_human_deadline(root,original)
        rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        context=TaskContext(root,'session',A.agent,root);permit=fixture_queue_permit(rt,context)
        data=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'原截止排队'}]},context)
        child=data['children'][0];fixture_queue_wait(rt,context,data['generation'],permit)
        def deadline(row):
            return row['business_deadline'],row['deadline_source_app'],row['deadline_source_user'],row['deadline_source_message']
        assert deadline(rt.shared_ledger.get(child['short_task_id']))==(2000,A.app_id,'ou_user','om_deadline_root')
        assert rt.shared_ledger.get(child['short_task_id'])['parent_task_id'] is None
        assert rt.record_human_deadline(root,BusinessDeadline(1500,A.app_id,'ou_user','om_deadline_root'))
        assert deadline(rt.shared_ledger.get(child['short_task_id']))==(1500,A.app_id,'ou_user','om_deadline_root')
        assert not rt.record_human_deadline(root,BusinessDeadline(1600,A.app_id,'ou_user','om_deadline_root'))
        assert not rt.record_human_deadline(root,BusinessDeadline(1400,A.app_id,'ou_other','om_deadline_root'))
        clock[0]=1501
        with SharedTaskLedger(rt.shared_ledger.path) as foreign:
            expired=foreign.sweep_expired(now=clock[0])
            assert [r['task_id'] for r in expired]==[child['short_task_id']]
            row=foreign.get(child['short_task_id'])
            assert row['status']=='timed_out' and row['terminal_reason']=='business_deadline'
            assert deadline(row)==(1500,A.app_id,'ou_user','om_deadline_root')
        rt._sweep_shared_timeouts();rt.task_control.apply_local_deadlines()
        assert rt.ledger.outgoing()[0]['state']=='cancelled'
        assert rt.shared_ledger.lease(child['short_task_id']) is None
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')==[]
        assert rt.sender.sent==[] and len(rt.ledger.jobs())==1


@pytest.mark.parametrize('recovery',['tick','restart','wrong_generation','wrong_root','wrong_actor','prior_cancel'])
def test_busy_deadline_retry_survives_actual_local_revocation(tmp_path,monkeypatch,recovery):
    import sqlite3
    import time
    from root_control_fixtures import A,fixture_queue_permit,fixture_queue_wait
    from test_task_cancellation import human_command
    from collab_probe.task_lifecycle import BusinessDeadline
    clock=[1000.0];monkeypatch.setattr(time,'time',lambda:clock[0])
    sender=Sender()
    def assert_recovered(rt):
        rt.tick();rt.tick()
        row=rt.shared_ledger.get(child['short_task_id'])
        if recovery in {'tick','restart'}:
            assert (row['business_deadline'],row['deadline_source_app'],row['deadline_source_user'],row['deadline_source_message'])==(
                1500,A.app_id,'ou_user','om_retry_root')
            assert (row['status'],row['terminal_reason'])==('timed_out','business_deadline')
            shared_enrollment=rt.shared_ledger.db.execute('SELECT state FROM shared_dispatch_enrollments WHERE task_id=?',
                (child['short_task_id'],)).fetchone()
            assert shared_enrollment['state']=='revoked'
        else:
            assert rt.shared_ledger.get(child['short_task_id'])==unrecoverable_shared
        assert rt.ledger.dispatch_enrollment(child['task_id'])==revoked
        assert rt.ledger.outgoing()[0]['state']=='cancelled'
        assert rt.shared_ledger.lease(child['short_task_id']) is None
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')==[]
        assert len(rt.ledger.jobs())==1 and rt.run_permits.snapshot()['active']==0
        assert sender.sent==[]
    with Runtime(A,tmp_path/'a',Engine(),sender,natural_collab=True) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_retry_root','原截止重试'))
        root=rt.ledger.jobs()[0]['task']
        assert rt.record_human_deadline(root,BusinessDeadline(2000,A.app_id,'ou_user','om_retry_root'))
        rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        context=TaskContext(root,'session',A.agent,root);permit=fixture_queue_permit(rt,context)
        data=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'原 queued child'}]},context)
        child=data['children'][0];fixture_queue_wait(rt,context,data['generation'],permit)
        blocker=sqlite3.connect(rt.shared_ledger.path,isolation_level=None)
        try:
            blocker.execute('BEGIN IMMEDIATE')
            rt.shared_ledger.db.execute('PRAGMA busy_timeout=0')
            assert rt.record_human_deadline(root,BusinessDeadline(1500,A.app_id,'ou_user','om_retry_root'))
            clock[0]=1501
            # The real write lock spans the original tick's local expiry cleanup.
            # A metadata retry may still encounter that same busy connection.
            try:rt.tick()
            except sqlite3.OperationalError as exc:assert 'locked' in str(exc)
            assert rt.ledger.task_stop(root)['reason']=='business_deadline'
            assert rt.ledger.task_stop(child['task_id'])['reason']=='business_deadline'
            revoked=rt.ledger.dispatch_enrollment(child['task_id'])
            assert revoked['state']=='revoked' and revoked['lease_json'] is None
            assert rt.ledger.outgoing()[0]['state']=='cancelled'
            assert rt.approval_recovery.store._guard(root)['business_deadline']==1500
            assert rt.shared_ledger.get(child['short_task_id'])['business_deadline']==2000
            assert rt.shared_ledger.get(child['short_task_id'])['status']=='queued'
            assert rt.shared_ledger.lease(child['short_task_id']) is None and sender.sent==[]
        finally:
            blocker.execute('ROLLBACK');blocker.close()
        # Corrupted identity evidence cannot become propagation authority, and
        # an original terminal cancellation cannot be rewritten as a deadline.
        if recovery=='wrong_generation':
            rt.shared_ledger.db.execute('UPDATE shared_dispatch_enrollments SET generation=generation+1 WHERE task_id=?',
                (child['short_task_id'],))
        elif recovery=='wrong_root':
            rt.ledger.db.execute('UPDATE task_links SET shared_root_id=? WHERE local_task_id=?',('different-root',root))
        elif recovery=='wrong_actor':
            rt.ledger.db.execute('UPDATE approval_task_guards SET deadline_source_user=? WHERE task_id=?',('ou_other',root))
        elif recovery=='prior_cancel':
            assert rt.shared_ledger.cancel(child['short_task_id'])
        unrecoverable_shared=rt.shared_ledger.get(child['short_task_id'])
        if recovery!='restart':assert_recovered(rt)
    if recovery=='restart':
        with Runtime(A,tmp_path/'a',Engine(),sender,natural_collab=True) as reopened:
            assert_recovered(reopened)


@pytest.mark.parametrize('healthy_target',['aux','hermes'])
def test_missing_proof_after_restart_does_not_veto_other_target_or_overtake_fifo(tmp_path,healthy_target):
    from root_control_fixtures import A,fixture_queue_permit,fixture_queue_wait
    from test_task_cancellation import human_command
    with Runtime(A,tmp_path/'a',Engine(),Sender(),natural_collab=True) as rt:
        ingress=RootIngress(rt,{'ou_user'});ingress.ingest(human_command('om_interrupted_root','旧根'))
        old_root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(old_root,'a1');rt.ledger.record_job_started(old_root,'a1','old_session')
        context=TaskContext(old_root,'old_session',A.agent,old_root);permit=fixture_queue_permit(rt,context)
        old=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'原 FIFO head'}]},context)['children'][0]
        with rt._permit_lock:
            assert rt._permits.pop(old_root)==permit
            assert rt.run_permits.release(permit)
        assert rt.ledger.peer_wait(old_root) is None
    sender=Sender()
    with Runtime(A,tmp_path/'a',Engine(),sender,natural_collab=True) as reopened:
        assert reopened.ledger.job(old_root)['state']=='blocked'
        ingress=RootIngress(reopened,{'ou_user'});ingress.ingest(human_command('om_healthy_root','独立根'))
        root=reopened.ledger.jobs()[-1]['task'];reopened.ledger.claim_job(root,'a2');reopened.ledger.record_job_started(root,'a2','new_session')
        context=TaskContext(root,'new_session',A.agent,root);permit=fixture_queue_permit(reopened,context)
        data=reopened.tools.call('collab_dispatch',{'tasks':[{'agent':healthy_target,'body':'原健康根'}]},context)
        child=data['children'][0]
        try:
            if healthy_target=='aux':
                assert reopened.target_queue.dispatch_one()=='om_1'
                assert sender.sent[0].mention_id==A.bindings['aux']
                assert reopened.shared_ledger.lease(child['short_task_id'])['state']=='sent'
            else:
                assert reopened.target_queue.dispatch_one() is None
                assert reopened.shared_ledger.lease(child['short_task_id']) is None
                assert sender.sent==[]
            assert reopened.shared_ledger.lease(old['short_task_id']) is None
            assert reopened.shared_ledger.get(old['short_task_id'])['status']=='queued'
        finally:fixture_queue_wait(reopened,context,data['generation'],permit)


@pytest.mark.parametrize('after_first_guard',[False,True])
def test_actual_inner_sql_refusal_distinguishes_zero_bytes_from_prior_guard_io(tmp_path,after_first_guard):
    import sqlite3
    from root_control_fixtures import A,fixture_queue_permit,fixture_queue_wait
    from test_task_cancellation import human_command
    trigger="CREATE TRIGGER reject_second_proof BEFORE UPDATE OF dispatch_write_state ON shared_tasks WHEN OLD.dispatch_write_state='started' AND NEW.dispatch_write_state='started' BEGIN SELECT RAISE(ABORT,'fixture second proof refusal'); END"
    class LaterGuardSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():self.sent.append(request)
            rt.shared_ledger.db.execute(trigger)
            with write_guard():return 'om_unreachable'
    sender=LaterGuardSender() if after_first_guard else Sender()
    with Runtime(A,tmp_path/'a',Engine(),sender,natural_collab=True) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_sql_root','原派单'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        context=TaskContext(root,'session',A.agent,root);permit=fixture_queue_permit(rt,context)
        data=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'原 SQL 派单'}]},context)
        child=data['children'][0]
        if not after_first_guard:rt.shared_ledger.db.execute(trigger)
        try:
            with pytest.raises(sqlite3.IntegrityError,match='second proof refusal'):rt.target_queue.dispatch_one()
            lease=rt.shared_ledger.lease(child['short_task_id'])
            assert len(sender.sent)==(1 if after_first_guard else 0)
            assert rt.shared_ledger.get(child['short_task_id'])['dispatch_message_id'] is None
            if after_first_guard:
                assert lease['state']=='unknown'
                assert rt.ledger.outgoing()[0]['state']=='unknown'
                assert rt.target_queue.dispatch_one() is None
                assert len(sender.sent)==1
            else:
                assert lease['state']=='revoked' and lease['evidence_code']=='writer_not_started'
                assert rt.ledger.outgoing()[0]['state']=='queued'
                assert rt.shared_ledger.get(child['short_task_id'])['dispatch_write_state']=='not_started'
                assert rt.shared_ledger.stop_requests(target_app_id='cli_h')==[]
                rt.shared_ledger.db.execute('DROP TRIGGER reject_second_proof')
                assert rt.target_queue.dispatch_one()=='om_1'
                assert len(sender.sent)==1
        finally:
            with rt._permit_lock:
                assert rt._permits.pop(root)==permit
                assert rt.run_permits.release(permit)


def test_queued_only_unreferenced_bot_result_is_audited_without_admission(tmp_path):
    from root_control_fixtures import A
    from test_task_cancellation import human_command
    with Runtime(A,tmp_path/'a',Engine(),Sender(),natural_collab=True) as rt:
        ingress=RootIngress(rt,{'ou_user'});ingress.ingest(human_command('om_audit_root','排队'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        child=rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'原 queued'}]},TaskContext(root,'session',A.agent,root))['children'][0]
        before_shared=rt.shared_ledger.get(child['short_task_id'])
        before={table:[tuple(r) for r in rt.ledger.db.execute('SELECT * FROM '+table)] for table in ('jobs','sends','batches','children','task_links')}
        raw=human_command('om_unreferenced_result','结果：没有引用和任务号')
        raw['event']['sender']={'sender_type':'bot','sender_id':{'open_id':A.bindings['hermes']}}
        assert ingress.ingest(raw)=='ignored'
        audits=rt.shared_ledger.list_unmatched()
        assert len(audits)==1
        audit=audits[0]
        assert (audit['chat_id'],audit['message_id'],audit['sender_open_id'],audit['peer_alias'],audit['parent_id'],audit['reason'])==(
            A.chat_id,'om_unreferenced_result',A.bindings['hermes'],'hermes',None,'unmatched')
        assert rt.shared_ledger.get(child['short_task_id'])==before_shared
        assert {table:[tuple(r) for r in rt.ledger.db.execute('SELECT * FROM '+table)] for table in before}==before
        assert rt.sender.sent==[] and rt.shared_ledger.lease(child['short_task_id']) is None


def test_deadline_metadata_without_accepted_root_cannot_create_queue_fact(tmp_path):
    from root_control_fixtures import A
    from collab_probe.task_lifecycle import BusinessDeadline
    with Runtime(A,tmp_path/'a',Engine(),Sender(),natural_collab=True) as rt:
        assert not rt.record_human_deadline('unbound',BusinessDeadline(2000,A.app_id,'ou_user','om_not_accepted'))
        assert rt.ledger.jobs()==[]
        assert rt.shared_ledger.db.execute('SELECT count(*) FROM shared_tasks').fetchone()[0]==0
        assert rt.sender.sent==[]
