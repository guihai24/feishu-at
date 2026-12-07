from dataclasses import replace
from threading import Event
import pytest
from collab_probe.feedback import FeedbackStore, FeedbackPump
from collab_probe.ledger import Ledger, LedgerError
from collab_probe.protocol import Envelope
from collab_probe.roster import Endpoint
C = Endpoint('codex', 'cli_c', 'oc_test', {'codex':'ou_c','hermes':'ou_h'})
E = Envelope('e1','child','parent','root','dispatch','hermes','codex','hermes','PRIVATE BODY')

def test_cumulative_and_conflict(tmp_path):
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C); s.register_receipt('om_1',E)
        s.stage_task('child','accepted','claim1'); s.stage_task('child','accepted','claim1')
        assert [i['emoji'] for i in s.items()]==['OK','Typing']
        with pytest.raises(LedgerError): s.register_receipt('om_1',replace(E,task_id='other'))
        with pytest.raises(LedgerError): s.register_receipt('om_2',E)
        assert 'PRIVATE BODY' not in '\n'.join(l.db.iterdump())
        s.register_receipt('local:test',replace(E,event_id='local'))
        assert len(s.items())==2

def test_restart_unknown_and_rollback(tmp_path):
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C)
        with pytest.raises(RuntimeError):
            with l.transaction():
                s.register_receipt('om_1',E); raise RuntimeError()
        assert s.items()==[]
        s.register_receipt('om_1',E); s.claim_one()
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C); s.recover(); s.recover()
        assert s.claim_one() is None
        assert s.items()[0]['state']=='unknown'
        with pytest.raises(LedgerError): FeedbackStore(l,replace(C,app_id='other',app_bindings=None))

def test_block_target_and_terminal_suppression(tmp_path):
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C); s.register_receipt('om_1',E)
        s.block_task('child','b1','execution_unknown')
        assert s.items()[-1]['state']=='target_unavailable'
        s.register_ordinary('om_root','ou_human')
        s.register_receipt('om_root_task',replace(E,event_id='r',task_id='root',parent_task_id=None))
        s.register_human('om_root_task','ou_human')
        s.block_task('child','b2','delivery_unknown')
        notice=s.items()[-1]; assert notice['target']=='ou_human'; assert notice['notice_uuid']
        s.stage_task('child','delivered','done')
        assert next(i for i in s.items() if i['key']==notice['key'])['state']=='obsolete'
        s.block_task('child','b3','lease_expired')
        assert s.items()[-1]['state']=='obsolete'

def test_abort_and_pump_network_outside_lock(tmp_path):
    started, release=Event(),Event()
    class Slow:
        def send(self,item): started.set(); release.wait(2); raise TimeoutError('SECRET')
        def find_reaction(self,item): return None
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C); s.register_receipt('om_1',E)
        p=FeedbackPump(s,Slow()); p.kick(); assert started.wait(1)
        with l.transaction(): l.db.execute("INSERT INTO root_aborts VALUES (?,?,?,?,?)",(C.scope,'root','now','manual','{}'))
        for _ in range(100): p.kick()
        release.set(); p.close()
        assert s.items()[0]['state']=='unknown'
        with pytest.raises(RuntimeError):
            p.reconcile(s.items()[0]['key'])
        assert s.items()[0]['state']=='unknown'
        s.block_task('child','b','lease_expired')
        assert all(i['state']!='pending' for i in s.items() if i['kind']=='notice')

def test_stage_event_conflict_and_result_not_parent_completion(tmp_path):
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C); s.register_receipt('om_1',E)
        s.register_receipt('om_result',replace(E,event_id='r1',kind='result'))
        s.stage_task('child','accepted','claim')
        with pytest.raises(LedgerError): s.stage_task('child','waiting','claim')
        assert [i['emoji'] for i in s.items() if i['message_id']=='om_result']==['OK']

def test_scope_existing_runtime_identity(tmp_path):
    with Ledger(tmp_path/'db') as l:
        l.db.execute('INSERT INTO runtime_identity VALUES (?)',('foreign:group',))
        with pytest.raises(LedgerError): FeedbackStore(l,C)

def test_pump_explicit_rejection_and_unknown_api_code(tmp_path):
    from collab_probe.feedback_transport import FeedbackRejected, FeedbackUncertain
    for error,state in [(FeedbackRejected(123),'rejected'),(FeedbackUncertain(500),'unknown')]:
        sent=Event()
        class Bad:
            def send(self,item): sent.set(); raise error
        with Ledger(tmp_path/str(error.code)) as l:
            s=FeedbackStore(l,C); s.register_receipt('om_1',E)
            p=FeedbackPump(s,Bad()); p.kick(); assert sent.wait(1); p.close()
            assert s.items()[0]['state']==state
            assert s.items()[0]['code']==error.code
            assert l.jobs()==[]

def test_real_ledger_completed_root_suppresses_notice(tmp_path):
    with Ledger(tmp_path/'db') as l:
        root=replace(E,event_id='root_event',task_id='root',parent_task_id=None)
        l.add_root(C.scope,'om_root',root,'ou_human')
        s=FeedbackStore(l,C); s.register_receipt('om_root',root); s.register_human('om_root','ou_human')
        s.register_receipt('om_1',E); s.block_task('child','block','execution_unknown')
        with l.transaction(): l.db.execute("UPDATE roots SET state='sent',message='om_final' WHERE task='root'")
        while s.claim_one() is not None: pass
        notice=next(i for i in s.items() if i['kind']=='notice')
        assert notice['state']=='obsolete'
        assert notice['source_agent']=='hermes'

def test_duplicate_emoji_still_binds_each_source_event(tmp_path):
    with Ledger(tmp_path/'db') as l:
        s=FeedbackStore(l,C); s.register_receipt('om_1',E)
        s.stage_task('child','accepted','a1'); s.stage_task('child','accepted','a2')
        with pytest.raises(LedgerError): s.stage_task('child','waiting','a2')

def test_real_root_execution_complete_does_not_suppress_delivery_unknown(tmp_path):
    from collab_probe.transport import Outgoing
    with Ledger(tmp_path/'db') as ledger:
        root = replace(E, event_id='root_event', task_id='root', parent_task_id=None)
        ledger.add_root(C.scope, 'om_root', root, 'ou_human')
        ledger.claim_job('root', 'attempt')
        ledger.record_job_started('root', 'attempt', 'host')
        ledger.save_job_output('root', 'attempt', 'done', [], 'completed')
        ledger.complete_root('root', Outgoing(C.app_id, C.chat_id, 'ou_human', 'fixed', '{}'))
        assert ledger.claim_root_send()['task'] == 'root'
        ledger.unknown_root_send('root')
        store = FeedbackStore(ledger, C)
        store.register_receipt('om_root', root)
        store.register_human('om_root', 'ou_human')
        store.block_task('root', 'delivery_event', 'delivery_unknown')
        notice = next(i for i in store.items() if i['kind'] == 'notice')
        assert notice['state'] == 'pending'
        assert any(i['emoji'] == 'Alarm' for i in store.items())
        claimed = []
        while (item := store.claim_one()) is not None:
            claimed.append(item)
        assert any(i['key'] == notice['key'] for i in claimed)


def test_close_waits_for_reconcile_and_disallows_new_work(tmp_path):
    from threading import Thread
    started, release, closed = Event(), Event(), Event()
    calls = []
    class Transport:
        def find_reaction(self, item):
            calls.append(item['key'])
            started.set()
            release.wait(2)
            return 'actual'
    with Ledger(tmp_path/'db') as ledger:
        store = FeedbackStore(ledger, C)
        store.register_receipt('om_1', E)
        key = store.claim_one()['key']
        store.unknown(key)
        pump = FeedbackPump(store, Transport())
        reconcile = Thread(target=pump.reconcile, args=(key,))
        reconcile.start()
        assert started.wait(1)
        closer = Thread(target=lambda: (pump.close(), closed.set()))
        closer.start()
        try:
            assert pump._stop.wait(1)
            assert not closed.wait(.1)
            with pytest.raises(RuntimeError):
                pump.reconcile(key)
        finally:
            release.set()
            reconcile.join(2)
            closer.join(2)
        assert closed.is_set()
        assert store.items()[0]['receipt'] == 'actual'
        with pytest.raises(RuntimeError):
            pump.reconcile(key)
        assert calls == [key]


@pytest.mark.parametrize('kind', ['stage', 'block'])
@pytest.mark.parametrize('receipt_first', [True, False])
def test_source_event_conflicts_are_symmetric(tmp_path, kind, receipt_first):
    with Ledger(tmp_path/'db') as ledger:
        store = FeedbackStore(ledger, C)
        store.register_receipt('om_1', E)
        def receipt():
            store.register_receipt('om_2', replace(E, event_id='shared'))
        def stage():
            if kind == 'stage':
                store.stage_task('child', 'accepted', 'shared')
            else:
                store.block_task('child', 'shared', 'delivery_unknown')
        first, second = (receipt, stage) if receipt_first else (stage, receipt)
        first()
        with pytest.raises(LedgerError):
            second()


@pytest.mark.parametrize('terminal', ['delivered', 'aborted'])
def test_notice_waiting_for_reconciliation_is_obsolete_before_api(tmp_path, terminal):
    from threading import Lock, Thread, current_thread
    reconciling, release, worker_waiting, drained = Event(), Event(), Event(), Event()
    sent = []
    class ObservedLock:
        def __init__(self): self.lock = Lock()
        def __enter__(self):
            if current_thread().name == 'feedback': worker_waiting.set()
            self.lock.acquire()
        def __exit__(self, *args): self.lock.release()
    class Transport:
        def find_reaction(self, item):
            reconciling.set()
            assert release.wait(5)
            return None
        def send(self, item):
            sent.append(item)
            if item['emoji'] == 'Typing': drained.set()
            return 'actual'
    with Ledger(tmp_path/'db') as ledger:
        store = FeedbackStore(ledger, C)
        root = replace(E, event_id='root_event', task_id='root', parent_task_id=None)
        store.register_receipt('om_root', root)
        store.register_human('om_root', 'ou_human')
        store.register_receipt('om_1', E)
        while (item := store.claim_one()) is not None: store.finish(item['key'], 'actual')
        store.stage_task('child', 'waiting', 'wait')
        unknown_key = store.claim_one()['key']; store.unknown(unknown_key)
        store.block_task('child', 'block', 'delivery_unknown')
        pump = FeedbackPump(store, Transport()); pump._network = ObservedLock()
        reconciler = Thread(target=pump.reconcile, args=(unknown_key,))
        reconciler.start()
        try:
            assert reconciling.wait(2)
            # Drain the blocked reaction first, leaving only the notice pending.
            item = store.claim_one(); store.finish(item['key'], 'actual')
            pump.kick(); assert worker_waiting.wait(2)
            if terminal == 'delivered': store.stage_task('child', 'delivered', 'done')
            else:
                with ledger.transaction():
                    ledger.db.execute('INSERT INTO root_aborts VALUES (?,?,?,?,?)', (C.scope, 'root', 'now', 'manual', '{}'))
            store.stage_task('child', 'accepted', 'drain')
            release.set()
            assert drained.wait(2)
        finally:
            release.set(); reconciler.join(2); pump.close()
        assert not any(item['kind'] == 'notice' for item in sent)
        assert next(i for i in store.items() if i['kind'] == 'notice')['state'] == 'obsolete'
        assert next(i for i in store.items() if i['key'] == unknown_key)['state'] == 'unknown'
