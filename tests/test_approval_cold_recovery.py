"""Cold startup retains private facts without acquiring a new execution."""
from types import SimpleNamespace
from threading import Event, Thread

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.approval_recovery import ApprovalRecovery
from collab_probe.approval_state import ApprovalStore
from collab_probe.ledger import Ledger
from approval_recovery_fixtures import make_intent, seed_intent, make_deadline_host, send_host_card
from approval_resident_fixtures import bound_resident, capture, resident_response
from test_approval_card import make_trigger


def observer(ledger, app_id='cli_test_app'):
    return ApprovalRecovery(SimpleNamespace(ledger=ledger,
        endpoint=SimpleNamespace(app_id=app_id, bindings={'codex':'ou_bot_1'}), engine=SimpleNamespace(approval_bridge=None)))


@pytest.mark.parametrize('state', ['pending', 'confirmed', 'declined', 'expired'])
def test_four_original_card_states_reopen_unchanged_without_replay(tmp_path, state):
    path = tmp_path / 'ledger.db'
    with Ledger(path) as ledger:
        intent = make_intent(tmp_path)
        handler, _ = seed_intent(ApprovalStore(ledger), intent)
        if state in {'confirmed', 'declined'}:
            handler.handle_trigger(make_trigger(action='approve' if state == 'confirmed' else 'reject'))
        elif state == 'expired':
            with ledger.transaction():
                ledger.db.execute("UPDATE approval_cards SET state='expired'")
    with Ledger(path) as ledger:
        store = ApprovalStore(ledger)
        before = dict(store.intent(intent.operation_key))
        recovery = observer(ledger)
        changes = ledger.db.total_changes
        rows = recovery.cold_start('cli_test_app')
        assert rows == [{'operation_key': 'op-key-1', 'decision': state,
            'delivery_state': 'not_sent', 'recovery_state': 'blocked',
            'reason': 'approval_historical_expired' if state == 'expired' else 'original_approval_process_lost'}]
        assert ledger.db.total_changes == changes
        assert store.intent(intent.operation_key) == before
        assert ApprovalCardHandler(ledger, 'cli_test_app').get('op-key-1')['state'] == state
        assert set(rows[0]) == {'operation_key', 'decision', 'delivery_state', 'recovery_state', 'reason'}


def test_late_original_card_records_first_decision_while_cold_blocked(tmp_path):
    path = tmp_path / 'ledger.db'
    with Ledger(path) as ledger:
        seed_intent(ApprovalStore(ledger), make_intent(tmp_path))
    with Ledger(path) as ledger:
        recovery = observer(ledger)
        recovery.cold_start('cli_test_app')
        handler = ApprovalCardHandler(ledger, 'cli_test_app')
        handler.handle_trigger(make_trigger(action='approve'))
        handler.handle_trigger(make_trigger(action='reject', token='duplicate'))
        assert recovery.status('op-key-1') == {'operation_key':'op-key-1', 'decision':'confirmed',
            'delivery_state':'not_sent', 'recovery_state':'blocked', 'reason':'original_approval_process_lost'}
        assert handler.get('op-key-1')['state'] == 'confirmed'
        assert handler.store.delivery('op-key-1')['state'] == 'not_sent'
        assert ledger.db.execute('SELECT count(*) FROM approval_grants').fetchone()[0] == 0


@pytest.mark.parametrize('state,reason,recovery_state', [
    ('unknown', 'approval_delivery_unknown', 'blocked'),
    ('attempting', 'approval_delivery_owner_unresolved', 'blocked'),
    ('delivered', 'decision_response_written', 'decision_delivered')])
def test_cold_status_never_resets_or_reconsumes_delivery(tmp_path, state, reason, recovery_state):
    with Ledger(tmp_path/'ledger.db') as ledger:
        store = ApprovalStore(ledger)
        handler, _ = seed_intent(store, make_intent(tmp_path))
        handler.handle_trigger(make_trigger())
        with ledger.transaction():
            ledger.db.execute('UPDATE approval_deliveries SET state=?,owner_claim=?', (state, 'original-writer'))
        before = store.delivery('op-key-1')
        recovery = observer(ledger)
        changes = ledger.db.total_changes
        assert recovery.cold_start('cli_test_app')[0] == {'operation_key':'op-key-1', 'decision':'confirmed',
            'delivery_state':state, 'recovery_state':recovery_state, 'reason':reason}
        assert store.delivery('op-key-1') == before
        assert ledger.db.total_changes == changes


@pytest.mark.parametrize('state,reason', [('attempting','approval_card_send_owner_unresolved'),
                                        ('unknown','approval_card_send_unknown')])
def test_cold_card_send_claim_is_not_lost_owner_proof(tmp_path, state, reason):
    with Ledger(tmp_path/'ledger.db') as ledger:
        store=ApprovalStore(ledger)
        seed_intent(store,make_intent(tmp_path))
        with ledger.transaction():
            ledger.db.execute('UPDATE approval_card_sends SET state=?,owner_claim=?',(state,'card-writer'))
        before=store.card_send('op-key-1')
        assert observer(ledger).cold_start('cli_test_app')[0]['reason']==reason
        assert store.card_send('op-key-1')==before


def test_legacy_missing_scope_retains_single_operation_decision_and_app_scope(tmp_path):
    with Ledger(tmp_path/'ledger.db') as ledger:
        handler=ApprovalCardHandler(ledger,'cli_test_app')
        handler.register_card('op-key-1',chat_id='oc_dm_1',message_id='om_card_1',expected_user='ou_owner_1',
            disclosure={'purpose':'old','impact':'unknown','risk':'medium'})
        other=ApprovalCardHandler(ledger,'cli_other')
        other.register_card('other',chat_id='oc_dm_other',message_id='om_other',expected_user='ou_other',
            disclosure={'purpose':'other','impact':'unknown','risk':'medium'})
        recovery=observer(ledger)
        assert recovery.cold_start('cli_test_app')==[{'operation_key':'op-key-1','decision':'pending',
            'delivery_state':None,'recovery_state':'blocked','reason':'legacy_operation_unverified'}]
        handler.handle_trigger(make_trigger())
        assert recovery.status('op-key-1')['decision']=='confirmed'
        assert recovery.status('other') is None
        assert ApprovalStore(ledger).intent('op-key-1')['task_id'] is None


def test_only_same_live_registered_request_is_resident_and_status_is_read_only(tmp_path):
    with bound_resident(tmp_path,decision=None) as row:
        recovery,intent=row['recovery'],row['intent']
        changes=row['runtime'].ledger.db.total_changes
        assert recovery.status(intent.operation_key)['recovery_state']=='resident'
        assert row['runtime'].ledger.db.total_changes==changes
        assert observer(row['runtime'].ledger).status(intent.operation_key)['reason']=='original_approval_process_lost'
        # A protocol reader stopped while its child remains alive is not resident.
        row['protocol'].close()
        assert row['child'].poll() is None
        assert recovery.status(intent.operation_key)['recovery_state']=='blocked'
        assert not row['proof'].exists()


def test_exclusive_owner_and_original_child_exit_do_not_prove_delivery_writer_loss(tmp_path):
    with bound_resident(tmp_path) as row:
        intent,store=row['intent'],row['store']
        claimed,release=Event(),Event()
        claims=[]
        def original_owner():
            claims.append(store.claim_delivery(intent.operation_key,binding=intent.binding,
                operation_digest=intent.operation_digest,position_json=intent.position_json,
                request_id_json=intent.request_id_json,owner_claim='original-writer'))
            claimed.set()
            release.wait()
        owner=Thread(target=original_owner,daemon=True)
        owner.start()
        try:
            assert claimed.wait(2) and claims==[True]
            assert not row['runtime']._lease.closed
            row['child'].terminate(); row['child'].wait(timeout=2)
            assert owner.is_alive()
            before=store.delivery(intent.operation_key)
            assert row['recovery'].cold_start('cli_test_app')[0]['reason']=='approval_delivery_owner_unresolved'
            assert store.delivery(intent.operation_key)==before
            store._recover_interrupted_deliveries('cli_test_app',lost_owner_claims={'different-owner'})
            assert store.delivery(intent.operation_key)==before
            # The test-owned original claimant now actually exits. Only this
            # explicit independent lifecycle evidence permits its exact sink.
            release.set();owner.join(2)
            assert not owner.is_alive()
            store._recover_interrupted_deliveries('cli_test_app',lost_owner_claims={'original-writer'})
            assert row['recovery'].cold_start('cli_test_app')[0]['reason']=='approval_delivery_unknown'
            assert store.delivery(intent.operation_key)['state']=='unknown'
            assert not row['proof'].exists()
        finally:
            release.set();owner.join(2)


def test_modern_disclosed_task_choice_survives_cold_block_without_activating_grant(tmp_path):
    runtime,handler,store,intent,_=make_deadline_host(tmp_path,grant_allowed=True)
    with runtime:
        assert runtime.ledger.claim_job(intent.binding.task_id,intent.binding.attempt)
        runtime.ledger.record_job_started(intent.binding.task_id,intent.binding.attempt,'original-host')
        send_host_card(handler,intent,grant=True)
        assert handler.get(intent.operation_key)['task_grant_disclosed']==1
        runtime.ledger.block_execution(intent.binding.task_id,intent.binding.attempt,'original_approval_process_lost')
        handler.handle_trigger(make_trigger(action='approve_task'))
        assert handler.get(intent.operation_key)['state']=='confirmed'
        assert store.delivery(intent.operation_key)['state']=='not_sent'
        assert not store.has_task_grant(intent.binding)
        assert runtime.ledger.db.execute('SELECT count(*) FROM approval_grants').fetchone()[0]==0
        handler.handle_trigger(make_trigger(action='approve_task',token='duplicate'))
        assert runtime.ledger.db.execute("SELECT count(*) FROM approval_audit WHERE kind='decision'").fetchone()[0]==1
        assert runtime.ledger.execution(intent.binding.task_id)['state']=='blocked'


@pytest.mark.parametrize('invalid', ['undisclosed','high_risk','not_allowed','wrong_actor','changed_scope','missing_source'])
def test_cold_block_does_not_authorize_invalid_expanded_task_choice(tmp_path,invalid):
    runtime,handler,store,intent,_=make_deadline_host(tmp_path,
        grant_allowed=invalid!='not_allowed',risk='high' if invalid=='high_risk' else 'medium')
    with runtime:
        assert runtime.ledger.claim_job(intent.binding.task_id,intent.binding.attempt)
        runtime.ledger.record_job_started(intent.binding.task_id,intent.binding.attempt,'original-host')
        send_host_card(handler,intent,grant=invalid!='undisclosed')
        runtime.ledger.block_execution(intent.binding.task_id,intent.binding.attempt,'original_approval_process_lost')
        with runtime.ledger.transaction():
            if invalid=='changed_scope':
                runtime.ledger.db.execute('UPDATE approval_intents SET cwd=?',(str(tmp_path/'other'),))
            if invalid=='missing_source':
                runtime.ledger.db.execute('DELETE FROM approval_human_sources')
        handler.handle_trigger(make_trigger(action='approve_task',
            operator_open_id='ou_other' if invalid=='wrong_actor' else 'ou_owner_1'))
        assert handler.get(intent.operation_key)['state']=='pending'
        assert store.delivery(intent.operation_key)['state']=='not_sent'
        assert runtime.ledger.db.execute('SELECT count(*) FROM approval_grants').fetchone()[0]==0


def test_cold_original_waiting_card_retains_choice_without_active_grant(tmp_path):
    from collab_probe.__main__ import configure_approval_recovery
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.runtime import Runtime
    from test_runtime import Sender
    with bound_resident(tmp_path,decision=None,grant=True) as row:
        intent,endpoint=row['intent'],row['runtime'].endpoint
        assert row['runtime'].ledger.execution(intent.binding.task_id)['state']=='waiting'
        assert not row['proof'].exists()
    engine=CodexEngine(tmp_path/'host',tmp_path/'empty-original')
    with Runtime(endpoint,tmp_path/'host',engine,Sender()) as runtime:
        handler=configure_approval_recovery(runtime,SimpleNamespace(endpoint=endpoint),engine,None)
        assert runtime.approval_recovery.status(intent.operation_key)['reason']=='original_approval_process_lost'
        handler.handle_trigger(make_trigger(action='approve_task'))
        store=runtime.approval_recovery.store
        assert handler.get(intent.operation_key)['state']=='confirmed'
        assert store.delivery(intent.operation_key)['state']=='not_sent'
        assert not store.has_task_grant(intent.binding), 'cold-blocked original waiting task must not activate grant'
        assert runtime.ledger.db.execute('SELECT count(*) FROM approval_grants').fetchone()[0]==0
        assert runtime.ledger.execution(intent.binding.task_id)['state']=='blocked'
        assert runtime.ledger.job(intent.binding.task_id)['state']=='blocked'
        assert runtime.ledger.db.execute('SELECT reason FROM execution_blocks WHERE task=? AND attempt=?',
            (intent.binding.task_id,intent.binding.attempt)).fetchone()[0]=='original_approval_process_lost'
        assert engine._runners=={}


@pytest.mark.parametrize('prepared',[False,True])
def test_cold_start_never_blocks_same_original_resident_or_prepared_response(tmp_path,prepared):
    with bound_resident(tmp_path,decision='confirmed' if prepared else None,grant=True) as row:
        recovery,intent,ledger=row['recovery'],row['intent'],row['runtime'].ledger
        if prepared:
            resolution=recovery.decide_resident(intent,wire_result={'decision':'accept'})
            assert resolution.operation_key==intent.operation_key
            assert row['store'].claim_delivery(intent.operation_key,binding=intent.binding,
                operation_digest=intent.operation_digest,position_json=intent.position_json,
                request_id_json=intent.request_id_json,owner_claim='prepared-original-writer')
        before=(ledger.execution(intent.binding.task_id),ledger.job(intent.binding.task_id),
            row['store'].delivery(intent.operation_key),row['store'].card_send(intent.operation_key))
        original_request=recovery._original_request
        def inspect_request(*args,**kwargs):
            assert not ledger.db.in_transaction
            assert not recovery._lock._is_owned()
            return original_request(*args,**kwargs)
        recovery._original_request=inspect_request
        changes=ledger.db.total_changes
        recovery.cold_start('cli_test_app')
        assert ledger.db.total_changes==changes
        assert before==(ledger.execution(intent.binding.task_id),ledger.job(intent.binding.task_id),
            row['store'].delivery(intent.operation_key),row['store'].card_send(intent.operation_key))
        if not prepared: row['handler'].handle_trigger(make_trigger(action='approve_task'))
        assert row['store'].has_task_grant(intent.binding)
        assert row['child'].poll() is None and not row['protocol']._stopped.is_set()
        assert not row['cancel'].is_set() and not row['proof'].exists()


def test_cold_start_waits_for_actual_original_writer_guard_then_rechecks_delivery(tmp_path):
    with bound_resident(tmp_path) as row:
        resolution=row['recovery'].decide_resident(row['intent'],wire_result={'decision':'accept'})
        written=[];observed=[];cold_done=Event()
        row['writer'].release.clear()
        caller=Thread(target=lambda:written.append(capture(resident_response,row,resolution)),daemon=True)
        def cold():
            observed.append(capture(row['recovery'].cold_start,'cli_test_app'))
            cold_done.set()
        worker=Thread(target=cold,daemon=True)
        try:
            caller.start();assert row['writer'].entered.wait(1)
            assert row['store'].delivery(resolution.operation_key)['state']=='attempting'
            worker.start()
            assert not cold_done.wait(.15), 'cold_start must wait for the actual writer task gate'
            row['writer'].release.set();caller.join(2);worker.join(2)
            assert not caller.is_alive() and not worker.is_alive()
            assert written==[True]
            assert observed[0][0]['delivery_state']=='delivered'
            assert row['runtime'].ledger.execution(row['intent'].binding.task_id)['state']!='blocked'
            assert row['store'].delivery(resolution.operation_key)['state']=='delivered'
        finally:
            row['writer'].release.set();caller.join(2)
            if worker.ident is not None:worker.join(2)


@pytest.mark.parametrize('change',['old_attempt','terminal','completed','expired','wrong_app'])
def test_cold_block_is_scoped_to_current_nonterminal_original_execution(tmp_path,change):
    with bound_resident(tmp_path,decision=None,grant=True) as row:
        ledger,intent=row['runtime'].ledger,row['intent']
        if change=='terminal':
            assert row['store'].stop_task(intent.binding.task_id,reason='user_cancel')
        elif change in {'old_attempt','completed','expired'}:
            with ledger.transaction():
                if change=='old_attempt':
                    ledger.db.execute('UPDATE executions SET attempt=? WHERE task=?',('new-attempt',intent.binding.task_id))
                    ledger.db.execute('UPDATE jobs SET session=? WHERE task=?',('new-host-session',intent.binding.task_id))
                elif change=='completed':
                    ledger.db.execute("UPDATE executions SET state='completed' WHERE task=?",(intent.binding.task_id,))
                    ledger.db.execute("UPDATE jobs SET state='completed' WHERE task=?",(intent.binding.task_id,))
                    ledger.db.execute("UPDATE roots SET state='completed' WHERE task=?",(intent.binding.root_id,))
                else:
                    ledger.db.execute("UPDATE approval_cards SET state='expired' WHERE operation_key=?",(intent.operation_key,))
        before=(ledger.execution(intent.binding.task_id),ledger.job(intent.binding.task_id),
            row['handler'].get(intent.operation_key),row['store'].delivery(intent.operation_key))
        # An empty new registry must not make an old attempt affect the current one.
        recovery=observer(ledger,app_id='cli_other' if change=='wrong_app' else 'cli_test_app')
        changes=ledger.db.total_changes
        recovery.cold_start('cli_other' if change=='wrong_app' else 'cli_test_app')
        assert ledger.db.total_changes==changes
        assert before==(ledger.execution(intent.binding.task_id),ledger.job(intent.binding.task_id),
            row['handler'].get(intent.operation_key),row['store'].delivery(intent.operation_key))
        assert row['child'].poll() is None and not row['protocol']._stopped.is_set()


def test_current_original_scope_missing_registration_blocks_without_touching_process_or_claims(tmp_path):
    with bound_resident(tmp_path,decision=None,grant=True) as row:
        intent,ledger=row['intent'],row['runtime'].ledger
        before=(row['store'].intent(intent.operation_key),row['store'].delivery(intent.operation_key),
            row['store'].card_send(intent.operation_key),row['handler'].get(intent.operation_key))
        cold=observer(ledger)
        cold.cold_start('cli_test_app')
        assert ledger.execution(intent.binding.task_id)['state']=='blocked'
        assert ledger.job(intent.binding.task_id)['state']=='blocked'
        assert before==(row['store'].intent(intent.operation_key),row['store'].delivery(intent.operation_key),
            row['store'].card_send(intent.operation_key),row['handler'].get(intent.operation_key))
        assert row['child'].poll() is None and not row['protocol']._stopped.is_set()
        assert not row['cancel'].is_set() and not row['proof'].exists()
