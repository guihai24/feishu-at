"""Actual channel evidence and SQLite claims, with only remote I/O replaced."""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
import importlib
import json
from pathlib import Path
import subprocess
import sys
import time

import pytest

from collab_probe.ledger import LedgerError
from decision_channel_helpers import RemoteDriver, channel_services, reply, service_class
from notification_helpers import ordinary, services
from test_muse_adapter import QueryAPI


def binding_module():
    assert (Path(__file__).resolve().parents[1] / 'collab_probe/codex_approval_binding.py').is_file(), 'host binding implementation required'
    return importlib.import_module('collab_probe.codex_approval_binding')


def wire(request_id=7):
    return dict(id=request_id, method='item/commandExecution/requestApproval', params=dict(
        threadId='thread-1', turnId='turn-1', itemId='item-1', startedAtMs=1000500,
        approvalId=None, kind='command', command='pwd', cwd='/tmp', commandActions=[]))


@contextmanager
def bound(path, *, choice='同意', decide=True, request=None, impact=None):
    with services(path / 'db') as (notifications, adapters):
        service = service_class()(notifications[0])
        api = QueryAPI(ordinary())
        api.responses['om_assignment']['data']['items'][0]['create_time'] = '1000000'
        module = binding_module()
        context = module.HostApprovalContext('session-1', 'thread-1', 'turn-1', 'item-1',
                                             'om_assignment', 'pwd', '/tmp', time.time() + 60, api)
        bindings = module.HostApprovalBindings(adapters[0].ledger, service)
        request = wire() if request is None else request
        registration = bindings.register(context, request, impact=impact)
        if decide:
            # Actual SDK request construction and the real service delivery/check chain.
            service.flush_one(RemoteDriver(service, api), api)
            notice = api.responses['om_dm_created']['data']['items'][0]
            answer = reply(api, notice, text=choice)
            match = service.match(answer['message_id'], api)
            assert match['key'] == registration['channel_key']
            service.record(match['key'], match['confirmation_message_id'], api)
        yield bindings, service, api, context, request, registration


def row(bindings, registration):
    return dict(bindings.ledger.db.execute('SELECT * FROM codex_approval_bindings WHERE binding_id=?',
                                         (registration['binding_id'],)).fetchone())


def claims(bindings):
    return bindings.ledger.db.execute('SELECT count(*) FROM codex_approval_response_claims').fetchone()[0]


def completed(*, status='completed', **changes):
    item = dict(type='commandExecution', id='item-1', command='pwd', cwd='/tmp',
                commandActions=[], status=status, exitCode=0, durationMs=20,
                aggregatedOutput='PRIVATE_OUTPUT_NEVER_PUBLIC')
    item.update(changes)
    return dict(threadId='thread-1', turnId='turn-1', completedAtMs=1003000, item=item)


@pytest.mark.parametrize(('choice', 'want'), [('同意', 'accept'), ('不同意', 'decline'), ('取消', 'decline')])
def test_real_channel_first_decision_claims_one_response_only(tmp_path, choice, want):
    with bound(tmp_path, choice=choice) as (bindings, service, api, context, request, registration):
        assert bindings.consume(registration['binding_id'], api) == {'request_id': 7, 'result': {'decision': want}}
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 1
        assert row(bindings, registration)['response_state'] == 'attempting'
        assert row(bindings, registration)['host_lifecycle'] == 'pending'
        bindings.note_response(registration['binding_id'], written=True)
        assert row(bindings, registration)['host_lifecycle'] == 'responded'
        assert service.check(registration['channel_key'], api)['host_acceptance'] == 'unsupported'


def test_no_decision_and_unknown_binding_do_not_claim(tmp_path):
    with bound(tmp_path, decide=False) as (bindings, _, api, _, _, registration):
        assert bindings.consume(registration['binding_id'], api) is None
        assert bindings.consume('unknown', api) is None
        assert claims(bindings) == 0


def test_context_is_frozen_private_and_disclosure_has_complete_scope(tmp_path):
    with bound(tmp_path) as (bindings, service, api, context, request, registration):
        with pytest.raises(FrozenInstanceError):
            context.command = 'whoami'
        assert 'api=' not in repr(context)
        operation = service.store.get(registration['channel_key'])
        text = json.dumps(operation['disclosure'], ensure_ascii=False)
        assert 'pwd' in text and '/tmp' in text
        stored = row(bindings, registration)
        assert json.loads(stored['params']) == request['params']
        assert json.loads(stored['source_snapshot']) == operation['snapshot']
        assert 'PRIVATE_OUTPUT' not in json.dumps(registration)


def test_operator_impact_is_delivered_reverified_and_immutable(tmp_path):
    impact='仅读取当前工作目录并回报路径'
    with bound(tmp_path,impact=impact) as (bindings,service,api,context,request,registration):
        operation=service.store.get(registration['channel_key'])
        assert operation['disclosure']['impact']==impact
        notice=json.loads(api.responses['om_dm_created']['data']['items'][0]['body']['content'])
        assert impact in json.dumps(notice,ensure_ascii=False)
        with pytest.raises(LedgerError):
            bindings.register(context,request,impact='修改另一个文件')
        assert claims(bindings)==0
        assert bindings.consume(registration['binding_id'],api)=={'request_id':7,'result':{'decision':'accept'}}
        assert bindings.consume(registration['binding_id'],api) is None


@pytest.mark.parametrize(('field', 'value'), [('source_message_id', 'om_other'), ('session', 'session-2'),
    ('thread_id', 'thread-2'), ('turn_id', 'turn-2'), ('item_id', 'item-2'),
    ('command', 'whoami'), ('cwd', '/private'), ('deadline', 0)])
def test_changed_context_cannot_reenter_binding(tmp_path, field, value):
    with bound(tmp_path) as (bindings, _, _, context, request, registration):
        with pytest.raises(LedgerError):
            bindings.register(replace(context, **{field: value}), request)
        assert claims(bindings) == 0


@pytest.mark.parametrize(('field', 'value'), [('threadId', 'thread-2'), ('turnId', 'turn-2'),
    ('itemId', 'item-2'), ('command', 'whoami'), ('cwd', '/private'), ('approvalId', 'approval-2'),
    ('kind', 'writeStdin'), ('startedAtMs', 1000501)])
def test_mutated_wire_params_cannot_consume(tmp_path, field, value):
    with bound(tmp_path) as (bindings, _, api, _, request, registration):
        request['params'][field] = value
        with pytest.raises(LedgerError): bindings.consume(registration['binding_id'], api)
        assert claims(bindings) == 0


@pytest.mark.parametrize('value', ['7', 8, True, None])
def test_changed_transport_identity_including_id_type_cannot_consume(tmp_path, value):
    with bound(tmp_path) as (bindings, _, api, _, request, registration):
        request['id'] = value
        with pytest.raises(LedgerError): bindings.consume(registration['binding_id'], api)
        assert claims(bindings) == 0


def test_same_reentry_is_idempotent_second_callback_cannot_reuse_source(tmp_path):
    with bound(tmp_path) as (bindings, _, api, context, request, registration):
        assert bindings.register(context, deepcopy(request))['binding_id'] == registration['binding_id']
        for changed in [wire('7'), wire(8), wire(7)]:
            if changed['id'] == 7: changed['params']['approvalId'] = 'new-approval'
            with pytest.raises(LedgerError): bindings.register(context, changed)
        assert bindings.consume(registration['binding_id'], api)['result']['decision'] == 'accept'


@pytest.mark.parametrize(('field', 'value'), [('kind', None), ('kind', 'writeStdin'), ('command', ''),
    ('cwd', ''), ('startedAtMs', True), ('approvalId', 8), ('environmentId', 8),
    ('command', 'x' * 241), ('cwd', 'x' * 241),
    ('networkApprovalContext', {'host': 'example.test', 'protocol': 'https'}),
    ('proposedNetworkPolicyAmendments', [{'host': 'example.test', 'action': 'allow'}])])
def test_unsupported_scope_and_pinned_schema_are_refused_before_registration(tmp_path, field, value):
    with bound(tmp_path, decide=False) as (bindings, service, _, context, _, _):
        changed = wire(9)
        changed['params'][field] = value
        if field in {'command', 'cwd'} and value: context = replace(context, **{field: value})
        with pytest.raises(LedgerError): bindings.register(context, changed)
        assert claims(bindings) == 0


def test_native_optional_hint_and_display_fields_still_emit_single_decision_only(tmp_path):
    request = wire()
    request['params']['availableDecisions'] = ['accept', 'acceptForSession', 'decline']
    request['params']['proposedExecpolicyAmendment'] = ['/usr/bin/touch', '/tmp/proof.txt']
    request['params']['futureDisplayHint'] = {'label': 'optional'}
    with bound(tmp_path, request=request) as (bindings, _, api, context, _, registration):
        response = bindings.consume(registration['binding_id'], api)
        assert response == {'request_id': 7, 'result': {'decision': 'accept'}}
        assert claims(bindings) == 1


def test_interrupt_does_not_overwrite_expired_terminal_state(tmp_path):
    with bound(tmp_path, decide=False) as (bindings, _, _, context, _, registration):
        bindings.expire(context.deadline + 1)
        assert row(bindings, registration)['host_lifecycle'] == 'expired'
        bindings.interrupt(context.thread_id, context.turn_id)
        assert row(bindings, registration)['host_lifecycle'] == 'expired'


def test_omitted_kind_preserves_raw_params_and_is_not_explicit_null(tmp_path):
    request = wire()
    request['params'].pop('kind')
    with bound(tmp_path, request=request) as (bindings, _, api, context, request, registration):
        assert 'kind' not in json.loads(row(bindings, registration)['params'])
        assert row(bindings, registration)['kind'] == 'command'
        assert bindings.consume(registration['binding_id'], api)['result']['decision'] == 'accept'
        request['params']['kind'] = None
        with pytest.raises(LedgerError): bindings.register(context, request)


@pytest.mark.parametrize(('mid', 'mutation'), [('om_assignment', 'edit'), ('om_assignment', 'delete'),
    ('om_dm_created', 'edit'), ('om_dm_created', 'delete'), ('om_dm_reply', 'edit'), ('om_dm_reply', 'delete')])
def test_official_source_disclosure_and_first_reply_are_rechecked(tmp_path, mid, mutation):
    with bound(tmp_path) as (bindings, _, api, _, _, registration):
        message = api.responses[mid]['data']['items'][0]
        if mutation == 'delete': message['deleted'] = True
        else:
            content = json.loads(message['body']['content'])
            if message['msg_type'] == 'post': content['zh_cn']['content'][0][0]['text'] += ' edited'
            else: content['text'] += ' edited'
            message['body']['content'] = json.dumps(content)
        with pytest.raises(LedgerError): bindings.consume(registration['binding_id'], api)
        assert claims(bindings) == 0


@pytest.mark.parametrize('event', ['resolved', 'interrupt', 'expire', 'completed', 'failed', 'declined'])
def test_terminal_event_before_consume_wins_without_response(tmp_path, event):
    with bound(tmp_path) as (bindings, _, api, _, _, registration):
        if event == 'resolved': bindings.resolved('thread-1', 7)
        elif event == 'interrupt': bindings.interrupt('thread-1', 'turn-1')
        elif event == 'expire': bindings.expire(time.time() + 120)
        else: bindings.item_completed(completed(status=event))
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 0


@pytest.mark.parametrize('event', ['interrupt', 'expire'])
def test_claim_then_actual_terminal_event_is_not_reverted_by_late_write(tmp_path, event):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        assert bindings.consume(registration['binding_id'], api)['result']['decision'] == 'accept'
        if event == 'interrupt': bindings.interrupt(context.thread_id, context.turn_id)
        else: bindings.expire(context.deadline + 1)
        want = 'interrupted' if event == 'interrupt' else 'expired'
        assert row(bindings, registration)['host_lifecycle'] == want
        assert row(bindings, registration)['response_state'] == 'attempting'
        bindings.note_response(registration['binding_id'], written=True)
        assert row(bindings, registration)['host_lifecycle'] == want
        assert row(bindings, registration)['response_state'] == 'written'
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 1


@pytest.mark.parametrize('resolved', [False, True])
def test_transmitted_uncompleted_turn_records_actual_interruption(tmp_path, resolved):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        bindings.consume(registration['binding_id'], api)
        bindings.note_response(registration['binding_id'], written=True)
        if resolved: bindings.resolved(context.thread_id, 7)
        bindings.interrupt(context.thread_id, context.turn_id)
        assert row(bindings, registration)['host_lifecycle'] == 'interrupted'
        assert row(bindings, registration)['response_state'] == 'written'
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 1


@pytest.mark.parametrize('event', ['interrupt', 'expire'])
@pytest.mark.parametrize('claimed', [False, True])
@pytest.mark.parametrize(('status', 'exit_code', 'duration'), [('completed', 0, 20), ('failed', 1, 35), ('declined', None, None)])
def test_official_completion_after_local_terminal_event_records_fact_without_reclaim(
        tmp_path, event, claimed, status, exit_code, duration):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        if claimed: bindings.consume(registration['binding_id'], api)
        if event == 'interrupt': bindings.interrupt(context.thread_id, context.turn_id)
        else: bindings.expire(context.deadline + 1)
        assert row(bindings, registration)['host_lifecycle'] == ('interrupted' if event == 'interrupt' else 'expired')
        bindings.item_completed(completed(status=status, exitCode=exit_code, durationMs=duration))
        stored = row(bindings, registration)
        assert stored['host_lifecycle'] == status
        assert stored['completed_at_ms'] == 1003000
        assert stored['exit_code'] == exit_code and stored['duration_ms'] == duration
        if claimed:
            bindings.note_response(registration['binding_id'], written=True)
            assert row(bindings, registration)['host_lifecycle'] == status
            assert row(bindings, registration)['response_state'] == 'written'
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == int(claimed)
        assert 'PRIVATE_OUTPUT' not in json.dumps(row(bindings, registration))


@pytest.mark.parametrize('status', ['completed', 'failed', 'declined'])
def test_actual_completion_is_not_overwritten_by_later_local_events(tmp_path, status):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        bindings.consume(registration['binding_id'], api)
        bindings.item_completed(completed(status=status))
        bindings.interrupt(context.thread_id, context.turn_id)
        bindings.expire(context.deadline + 1)
        bindings.resolved(context.thread_id, 7)
        bindings.note_response(registration['binding_id'], written=True)
        stored = row(bindings, registration)
        assert stored['host_lifecycle'] == status and stored['completed_at_ms'] == 1003000
        assert stored['exit_code'] == 0 and stored['duration_ms'] == 20
        assert stored['response_state'] == 'written'
        assert claims(bindings) == 1


@pytest.mark.parametrize('receipt', ['written', 'resolved'])
def test_expiry_does_not_erase_actual_transmission_or_resolution(tmp_path, receipt):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        bindings.consume(registration['binding_id'], api)
        if receipt == 'written': bindings.note_response(registration['binding_id'], written=True)
        else: bindings.resolved(context.thread_id, 7)
        bindings.expire(context.deadline + 1)
        stored = row(bindings, registration)
        assert stored['host_lifecycle'] == ('responded' if receipt == 'written' else 'resolved')
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 1


def test_unconfirmed_write_failure_may_expire_without_releasing_claim(tmp_path):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        bindings.consume(registration['binding_id'], api)
        bindings.note_response(registration['binding_id'], written=False)
        bindings.expire(context.deadline + 1)
        assert row(bindings, registration)['host_lifecycle'] == 'expired'
        assert row(bindings, registration)['response_state'] == 'unknown'
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 1


def test_typed_resolved_unknown_callbacks_and_inprogress_do_not_resolve(tmp_path):
    with bound(tmp_path) as (bindings, _, api, _, _, registration):
        bindings.resolved('thread-1', '7')
        bindings.resolved('other-thread', 7)
        bindings.item_completed(completed(id='unknown-item'))
        bindings.item_completed(completed(status='inProgress'))
        bindings.interrupt('thread-1', 'other-turn')
        assert bindings.consume(registration['binding_id'], api)['result']['decision'] == 'accept'


@pytest.mark.parametrize('changes', [{'command': 'whoami'}, {'cwd': '/private'}, {'type': 'fileChange'},
    {'status': 'bogus'}, {'exitCode': True}, {'durationMs': -1}, {'commandActions': None}])
def test_wrong_item_completion_cannot_promote_lifecycle(tmp_path, changes):
    with bound(tmp_path) as (bindings, _, _, _, _, registration):
        with pytest.raises(LedgerError): bindings.item_completed(completed(**changes))
        assert row(bindings, registration)['host_lifecycle'] == 'pending'


def test_full_item_params_required_and_output_is_not_persisted(tmp_path):
    with bound(tmp_path) as (bindings, _, api, _, _, registration):
        with pytest.raises(LedgerError): bindings.item_completed(completed()['item'])
        bindings.consume(registration['binding_id'], api)
        bindings.resolved('thread-1', 7)
        bindings.item_completed(completed())
        bindings.note_response(registration['binding_id'], written=True)
        stored = row(bindings, registration)
        assert stored['host_lifecycle'] == 'completed' and stored['response_state'] == 'written'
        assert stored['exit_code'] == 0 and stored['duration_ms'] == 20
        assert 'PRIVATE_OUTPUT' not in json.dumps(stored)


def test_old_recorded_channel_agreement_cannot_be_adopted_by_a_new_host_binding(tmp_path):
    with channel_services(tmp_path) as (service, api, key):
        service.record(key, 'om_dm_reply', api)
        module = binding_module()
        context = module.HostApprovalContext('new-session', 'thread-1', 'turn-1', 'item-1',
                                             'om_assignment', 'pwd', '/tmp', time.time() + 60, api)
        bindings = module.HostApprovalBindings(service.store.ledger, service)
        with pytest.raises(LedgerError): bindings.register(context, wire())
        assert claims(bindings) == 0
        assert bindings.ledger.db.execute('SELECT count(*) FROM codex_approval_bindings').fetchone()[0] == 0


@pytest.mark.parametrize(('column', 'value'), [('params', '{}'), ('params_sha', '0' * 64),
    ('source_snapshot', '{}'), ('command', 'whoami'), ('cwd', '/private'), ('transport_id', '8'),
    ('transport_type', 'str'), ('session', 'session-2'), ('turn_id', 'turn-2'),
    ('item_id', 'item-2'), ('approval_id', 'new-approval'), ('kind', 'writeStdin')])
def test_persisted_binding_tamper_cannot_approve_a_different_operation(tmp_path, column, value):
    with bound(tmp_path) as (bindings, _, api, _, _, registration):
        with bindings.ledger.transaction():
            bindings.ledger.db.execute(f'UPDATE codex_approval_bindings SET {column}=? WHERE binding_id=?',
                                       (value, registration['binding_id']))
        with pytest.raises(LedgerError): bindings.consume(registration['binding_id'], api)
        assert claims(bindings) == 0


def test_same_item_distinct_approval_id_needs_its_own_fresh_original_request(tmp_path):
    with bound(tmp_path, decide=False) as (bindings, _, api, context, _, first):
        second_message = deepcopy(api.responses['om_assignment'])
        second_message['data']['items'][0]['message_id'] = 'om_second'
        api.responses['om_second'] = second_message
        request = wire('7')
        request['params']['approvalId'] = 'approval-2'
        second = bindings.register(replace(context, source_message_id='om_second'), request)
        assert second['binding_id'] != first['binding_id']
        assert second['channel_key'] != first['channel_key']
        bindings.resolved('thread-1', 7)
        assert row(bindings, first)['host_lifecycle'] == 'resolved'
        assert row(bindings, second)['host_lifecycle'] == 'pending'
        bindings.item_completed(completed())
        assert row(bindings, first)['host_lifecycle'] == 'completed'
        assert row(bindings, second)['host_lifecycle'] == 'completed'


def test_real_official_reads_during_consumption_are_outside_sql_transactions(tmp_path):
    with bound(tmp_path) as (bindings, _, api, _, _, registration):
        get = api.get_message
        def read(mid):
            assert not bindings.ledger.db.in_transaction
            return get(mid)
        api.get_message = read
        assert bindings.consume(registration['binding_id'], api)['result']['decision'] == 'accept'


def test_exact_reentry_does_not_hide_current_snapshot_while_official_read_waits(tmp_path):
    with bound(tmp_path) as (bindings, _, api, context, request, registration):
        get = api.get_message
        consumed = []
        fired = False
        def read(mid):
            nonlocal fired
            if not fired:
                fired = True
                consumed.append(bindings.consume(registration['binding_id'], api))
            return get(mid)
        api.get_message = read
        bindings.register(context, request)
        assert consumed == [{'request_id': 7, 'result': {'decision': 'accept'}}]
        assert claims(bindings) == 1


@pytest.mark.parametrize('method', ['item/fileChange/requestApproval', 'item/permissions/requestApproval', 'unknown'])
def test_other_approval_methods_are_not_bound(tmp_path, method):
    with bound(tmp_path, decide=False) as (bindings, _, _, context, _, _):
        request = wire(8)
        request['method'] = method
        with pytest.raises(LedgerError): bindings.register(context, request)
        assert claims(bindings) == 0


def test_write_failure_and_recreated_binder_never_retry_unknown(tmp_path):
    with bound(tmp_path) as (bindings, service, api, context, request, registration):
        bindings.consume(registration['binding_id'], api)
        bindings.note_response(registration['binding_id'], written=False)
        assert row(bindings, registration)['response_state'] == 'unknown'
        fresh = binding_module().HostApprovalBindings(bindings.ledger, service)
        assert fresh.consume(registration['binding_id'], api) is None
        fresh.register(context, request)
        assert fresh.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 1


def test_new_binder_requires_current_registration_and_crash_attempt_stays_unknown(tmp_path):
    with bound(tmp_path) as (bindings, service, api, context, request, registration):
        fresh = binding_module().HostApprovalBindings(bindings.ledger, service)
        assert fresh.consume(registration['binding_id'], api) is None
        bindings.consume(registration['binding_id'], api)
        fresh.register(context, request)
        assert row(bindings, registration)['response_state'] == 'unknown'
        assert fresh.consume(registration['binding_id'], api) is None


@pytest.mark.parametrize('event', ['resolved', 'interrupt', 'expire', 'completed'])
def test_lifecycle_during_initial_official_registration_read_cannot_be_lost(tmp_path, event):
    with services(tmp_path / 'db') as (ss, aa):
        service = service_class()(ss[0])
        api = QueryAPI(ordinary())
        api.responses['om_assignment']['data']['items'][0]['create_time'] = '1000000'
        module = binding_module()
        context = module.HostApprovalContext('session-1', 'thread-1', 'turn-1', 'item-1',
                                             'om_assignment', 'pwd', '/tmp', time.time() + 60, api)
        bindings = module.HostApprovalBindings(aa[0].ledger, service)
        get = api.get_message
        fired = False
        def read(mid):
            nonlocal fired
            assert not bindings.ledger.db.in_transaction
            if not fired:
                fired = True
                if event == 'resolved': bindings.resolved('thread-1', 7)
                elif event == 'interrupt': bindings.interrupt('thread-1', 'turn-1')
                elif event == 'expire': bindings.expire(context.deadline + 1)
                else: bindings.item_completed(completed())
            return get(mid)
        api.get_message = read
        registration = bindings.register(context, wire())
        service.flush_one(RemoteDriver(service, api), api)
        answer = reply(api, api.responses['om_dm_created']['data']['items'][0])
        service.record(registration['channel_key'], answer['message_id'], api)
        assert bindings.consume(registration['binding_id'], api) is None
        assert claims(bindings) == 0


@pytest.mark.parametrize('race', ['consume', 'resolved', 'interrupt', 'expire'])
def test_two_real_processes_single_response_or_terminal_claim(tmp_path, race):
    with bound(tmp_path) as (bindings, _, api, context, _, registration):
        responses = tmp_path / 'responses.json'
        responses.write_text(json.dumps(api.responses))
        bid = registration['binding_id']
        deadline = context.deadline
    code = '''
import json,sys,time
from pathlib import Path
sys.path.insert(0,str(Path.cwd()/'tests'))
from notification_helpers import services
from decision_channel_helpers import service_class
from test_muse_adapter import QueryAPI
from test_codex_approval_binding import wire
from collab_probe.codex_approval_binding import HostApprovalContext,HostApprovalBindings
with services(Path(sys.argv[1])) as (ss,aa):
 api=QueryAPI(*json.loads(Path(sys.argv[2]).read_text()).values())
 svc=service_class()(ss[0]); b=HostApprovalBindings(aa[0].ledger,svc)
 c=HostApprovalContext('session-1','thread-1','turn-1','item-1','om_assignment','pwd','/tmp',float(sys.argv[4]),api)
 b.register(c,wire())
 Path(sys.argv[5]).write_text('ready')
 while not Path(sys.argv[6]).exists():time.sleep(.005)
 action=sys.argv[7]
 if action=='resolved':b.resolved('thread-1',7);result=None
 elif action=='interrupt':b.interrupt('thread-1','turn-1');result=None
 elif action=='expire':b.expire(float(sys.argv[4])+1);result=None
 else:
  for _ in range(100):
   result=b.consume(sys.argv[3],api)
   if result is not None:break
   time.sleep(.005)
 print(json.dumps(result))
'''
    start = tmp_path / 'start'
    children = []
    try:
        for index, action in enumerate(['consume', race]):
            args = [sys.executable, '-c', code, str(tmp_path / 'db'), str(responses), bid, str(deadline),
                    str(tmp_path / f'ready-{index}'), str(start), action]
            children.append(subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        until = time.monotonic() + 8
        while not all((tmp_path / f'ready-{index}').exists() for index in range(2)):
            assert time.monotonic() < until
            time.sleep(.01)
        start.write_text('go')
        outcomes = []
        for child in children:
            out, err = child.communicate(timeout=8)
            assert child.returncode == 0 and err == ''
            outcomes.append(json.loads(out))
        with services(tmp_path / 'db') as (notifications, adapters):
            count = adapters[0].ledger.db.execute('SELECT count(*) FROM codex_approval_response_claims').fetchone()[0]
            assert count == sum(result is not None for result in outcomes)
            assert count == 1 if race == 'consume' else count in {0, 1}
            if race != 'consume':
                lifecycle = adapters[0].ledger.db.execute('SELECT host_lifecycle FROM codex_approval_bindings WHERE binding_id=?', (bid,)).fetchone()[0]
                assert lifecycle == {'resolved': 'resolved', 'interrupt': 'interrupted', 'expire': 'expired'}[race]
            # Both real child processes have exited without note_response().
            # A new current registration may record unknown, never reclaim it.
            if count:
                module = binding_module()
                service = service_class()(notifications[0])
                api = QueryAPI(*json.loads(responses.read_text()).values())
                bindings = module.HostApprovalBindings(adapters[0].ledger, service)
                context = module.HostApprovalContext('session-1', 'thread-1', 'turn-1', 'item-1',
                                                     'om_assignment', 'pwd', '/tmp', deadline, api)
                registration = bindings.register(context, wire())
                assert row(bindings, registration)['response_state'] == 'unknown'
                assert bindings.consume(bid, api) is None
    finally:
        for child in children:
            if child.poll() is None: child.kill(); child.communicate(timeout=3)
