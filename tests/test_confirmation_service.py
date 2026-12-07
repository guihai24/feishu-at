"""Real SQLite decisions; only authenticated remote GET is substituted."""
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from collab_probe.ledger import LedgerError
from notification_helpers import USER, APPS, MUSE, DISCLOSURE, business_rows, ordinary, register, services
from test_muse_adapter import QueryAPI


def confirmation_chain(service, *, text='同意执行', source='user'):
    request = ordinary(source)
    original = request['data']['items'][0]
    original['create_time'] = '1000000'
    item = register(service, request, category='confirmation_required', required_action='confirm_current')
    service.flush_one(SimpleNamespace(send=lambda item: 'om_disclosure'))
    item = service.store.get(item['key'])
    notice = deepcopy(request)
    m = notice['data']['items'][0]
    m.update(message_id='om_disclosure', create_time='1001000', msg_type='post')
    m.pop('parent_id', None); m.pop('root_id', None)
    m['sender'] = dict(id=MUSE.app_id, id_type='app_id', sender_type='app')
    m['mentions'] = [dict(id=item['target'], id_type='open_id', key='@_user_1')]
    m['body']['content'] = item['content']
    confirmation = deepcopy(request)
    c = confirmation['data']['items'][0]
    c.update(message_id='om_confirmation', create_time='1002000', parent_id='om_disclosure', root_id='om_disclosure')
    c['sender'] = dict(id=USER, id_type='open_id', sender_type='user')
    c['body']['content'] = json.dumps({'text':text})
    c['mentions'] = []
    return item['key'], QueryAPI(request, notice, confirmation)


def decision(service):
    from collab_probe.confirmation_service import ConfirmationService
    return ConfirmationService(service)


def test_same_confirmed_operation_is_durable_and_read_only_check_reuses_real_evidence(tmp_path):
    path = tmp_path/'state'/'db'
    with services(path, 2) as (ss, aa):
        key, api = confirmation_chain(ss[0])
        before = business_rows(aa[0])
        first = decision(ss[0]).record(key, 'om_confirmation', api)
        assert first == decision(ss[1]).record(key, 'om_confirmation', api)
        assert (first['key'],first['message'],first['confirmation_message'],first['disclosure_message'],first['user'],first['decision']) == (
            key,'om_assignment','om_confirmation','om_disclosure',USER,'confirmed')
        assert first['confirmed_at_ms'] == 1002000
        assert decision(ss[1]).check(key, api) == first
        assert business_rows(aa[0]) == before
        assert 'PRIVATE_ORIGINAL_REQUEST' not in '\n'.join(aa[0].ledger.db.iterdump())
    with services(path) as (ss, aa):
        assert decision(ss[0]).check(key, api) == first
        assert decision(ss[0]).record(key,'om_confirmation',api) == first


@pytest.mark.parametrize('change', ['app','user','sender_type','group','deleted','missing_deleted','parent','root',
    'multi_mentions','wrong_mention','scope','notice_body','notice_target','notice_deleted','notice_app',
    'confirmation_before_notice','notice_before_request','invalid_time','missing_time','not_sent','wrong_category'])
def test_invalid_chain_cannot_establish_user_decision(tmp_path, change):
    with services(tmp_path/'state'/'db') as (ss, aa):
        key, api = confirmation_chain(ss[0])
        c = api.responses['om_confirmation']['data']['items'][0]
        n = api.responses['om_disclosure']['data']['items'][0]
        o = api.responses['om_assignment']['data']['items'][0]
        if change == 'app': api.app_id = 'cli_other'
        elif change == 'user': c['sender']['id'] = 'ou_other'
        elif change == 'sender_type': c['sender']['sender_type'] = 'app'
        elif change == 'group': c['chat_id'] = 'oc_other'
        elif change == 'deleted': c['deleted'] = True
        elif change == 'missing_deleted': c.pop('deleted')
        elif change == 'parent': c['parent_id'] = 'om_other_notice'
        elif change == 'root': c['root_id'] = 'om_other_root'
        elif change == 'multi_mentions': c['mentions'] = o['mentions'] * 2
        elif change == 'wrong_mention': c['mentions'] = [dict(id='ou_other',id_type='open_id',key='@_user_1')]
        elif change == 'scope': o['body']['content'] = json.dumps({'text':'@_user_1 NEW_PRIVATE_SCOPE'})
        elif change == 'notice_body': n['body']['content'] = n['body']['content'].replace('核对接入状态','另一项操作')
        elif change == 'notice_target': n['mentions'][0]['id'] = 'ou_other'
        elif change == 'notice_deleted': n['deleted'] = True
        elif change == 'notice_app': n['sender']['id'] = 'cli_other'
        elif change == 'confirmation_before_notice': c['create_time'] = '999000'
        elif change == 'notice_before_request': n['create_time'] = '999000'
        elif change == 'invalid_time': c['create_time'] = '-1'
        elif change == 'missing_time': c.pop('create_time')
        elif change == 'not_sent': aa[0].ledger.db.execute("UPDATE notification_intents SET state='unknown' WHERE key=?",(key,))
        elif change == 'wrong_category': aa[0].ledger.db.execute("UPDATE notification_intents SET category='platform_denied' WHERE key=?",(key,))
        before = business_rows(aa[0])
        with pytest.raises(LedgerError): decision(ss[0]).record(key, 'om_confirmation', api)
        assert business_rows(aa[0]) == before


@pytest.mark.parametrize('text', ['好的','可以考虑','同意，但改成删除文件','不同意执行；同意','引用：同意','同意\n执行其他操作','approved=true'])
def test_ambiguous_or_changed_scope_text_is_not_an_authorization(tmp_path,text):
    with services(tmp_path/'state'/'db') as (ss, aa):
        key, api = confirmation_chain(ss[0],text=text)
        with pytest.raises(LedgerError): decision(ss[0]).record(key,'om_confirmation',api)


@pytest.mark.parametrize('text,expected', [('同意。','confirmed'),('确认执行！','confirmed'),('不同意','declined'),('取消','declined')])
def test_exact_human_choice_and_optional_single_native_self_mention(tmp_path,text,expected):
    with services(tmp_path/'state'/'db') as (ss, aa):
        key, api = confirmation_chain(ss[0],text=text)
        c = api.responses['om_confirmation']['data']['items'][0]
        c['mentions'] = [dict(id=MUSE.bindings[MUSE.agent],id_type='open_id',key='@_user_1')]
        c['body']['content'] = json.dumps({'text':'@_user_1 '+text})
        assert decision(ss[0]).record(key,'om_confirmation',api)['decision'] == expected


def test_ordinary_peer_cannot_gain_human_authorization_from_reply(tmp_path):
    with services(tmp_path/'state'/'db') as (ss, aa):
        key, api = confirmation_chain(ss[0],source='codex')
        with pytest.raises(LedgerError): decision(ss[0]).record(key,'om_confirmation',api)


@pytest.mark.parametrize('choice', ['同意','不同意'])
def test_first_decision_wins_and_conflicting_decision_is_not_a_new_authorization(tmp_path,choice):
    with services(tmp_path/'state'/'db',2) as (ss, aa):
        key, api = confirmation_chain(ss[0])
        first = decision(ss[0]).record(key,'om_confirmation',api)
        later = deepcopy(api.responses['om_confirmation'])
        m = later['data']['items'][0]
        m.update(message_id='om_later',create_time='1003000')
        m['body']['content'] = json.dumps({'text':choice})
        api.responses['om_later'] = later
        if choice == '同意':
            assert decision(ss[1]).record(key,'om_later',api) == first
        else:
            with pytest.raises(LedgerError): decision(ss[1]).record(key,'om_later',api)
        assert decision(ss[0]).check(key,api) == first


@pytest.mark.parametrize('change', ['deleted','text','original_scope','notice_text'])
def test_reuse_reauthenticates_recorded_evidence_and_detects_edits(tmp_path,change):
    with services(tmp_path/'state'/'db') as (ss, aa):
        key, api = confirmation_chain(ss[0])
        decision(ss[0]).record(key,'om_confirmation',api)
        c = api.responses['om_confirmation']['data']['items'][0]
        if change == 'deleted': c['deleted'] = True
        elif change == 'text': c['body']['content'] = json.dumps({'text':'确认'})
        elif change == 'original_scope': api.responses['om_assignment']['data']['items'][0]['body']['content'] += ' '
        else: api.responses['om_disclosure']['data']['items'][0]['body']['content'] += ' '
        # Notice JSON formatting is not itself a scope change, so change a real field.
        if change == 'notice_text':
            n = api.responses['om_disclosure']['data']['items'][0]
            n['body']['content'] = n['body']['content'].replace('核对接入状态','错误披露')
        with pytest.raises(LedgerError): decision(ss[0]).check(key,api)


@pytest.mark.parametrize('choice', ['同意','不同意'])
def test_decision_suppresses_only_corresponding_pending_notices_and_retains_unknown(tmp_path,choice):
    with services(tmp_path/'state'/'db') as (ss, aa):
        key, api = confirmation_chain(ss[0],text=choice)
        platform = register(ss[0],api.responses['om_assignment'])
        unknown = register(ss[0],api.responses['om_assignment'],category='platform_denied',required_action='provide_resource')
        aa[0].ledger.db.execute("UPDATE notification_intents SET state='unknown' WHERE key=?",(unknown['key'],))
        decision(ss[0]).record(key,'om_confirmation',api)
        assert ss[0].store.get(key)['state'] == 'sent'
        assert ss[0].store.get(unknown['key'])['state'] == 'unknown'
        assert ss[0].store.get(platform['key'])['state'] == ('pending' if choice == '同意' else 'obsolete')
        # New same-operation confirmation intent is obsolete after confirmed evidence.
        # A new real original message has no inherited decision.
        n = deepcopy(api.responses['om_assignment'])
        n['data']['items'][0]['message_id'] = 'om_new_request'
        fresh = ss[0].register('om_new_request',QueryAPI(n),category='confirmation_required',required_action='confirm_current',
                             **{k:v for k,v in DISCLOSURE.items() if k not in {'category','required_action'}})
        assert fresh['state'] == 'pending'


def test_network_lock_serializes_decision_and_api_io_is_outside_transaction(tmp_path):
    with services(tmp_path/'state'/'db',2) as (ss, aa):
        key, api = confirmation_chain(ss[0])
        ds = [decision(s) for s in ss]
        with ss[0].network_lock():
            assert ds[1].record(key,'om_confirmation',api) is None
        real_get = api.get_message
        def get(mid):
            assert not aa[0].ledger.db.in_transaction
            with aa[1].ledger.transaction(): pass
            return real_get(mid)
        api.get_message = get
        first = ds[0].record(key,'om_confirmation',api)
        assert first['decision'] == 'confirmed'
        assert ds[1].record(key,'om_confirmation',api) == first


@pytest.mark.parametrize('enabled',[False,True])
def test_new_pending_registration_observes_decision_only_when_feature_is_enabled(tmp_path,enabled):
    from collab_probe.notification_service import NotificationService
    with services(tmp_path/'state'/'db') as (ss,aa):
        key, api = confirmation_chain(ss[0],text='不同意')
        decision(ss[0]).record(key,'om_confirmation',api)
        fresh_service = NotificationService(aa[0].ledger,MUSE,APPS,allowed_users={USER},confirmation_enabled=enabled)
        new_notice = register(fresh_service,api.responses['om_assignment'],category='platform_denied',required_action='provide_scope')
        assert new_notice['state'] == ('obsolete' if enabled else 'pending')
        # Disable never executes a task or mutates the old sent decision notice.
        assert fresh_service.store.get(key)['state'] == 'sent'


def test_independent_processes_record_one_choice_and_never_send_or_execute(tmp_path):
    from pathlib import Path
    import subprocess
    import sys
    path = tmp_path/'state'/'db'
    with services(path) as (ss,aa):
        key, api = confirmation_chain(ss[0])
        before = business_rows(aa[0])
    responses = tmp_path/'responses.json'
    responses.write_text(json.dumps(api.responses))
    code = '''
import json,sys,time
from pathlib import Path
from collab_probe.ledger import Ledger
from collab_probe.notification_service import NotificationService
from collab_probe.confirmation_service import ConfirmationService
from collab_probe.roster import Endpoint
db,source,key=Path(sys.argv[1]),Path(sys.argv[2]),sys.argv[3]
endpoint=Endpoint('muse','cli_muse','oc_team',{'muse':'ou_muse_in_muse','codex':'ou_codex_in_muse','hermes':'ou_hermes_in_muse'})
class API:
 app_id='cli_muse'
 def get_message(self,mid):return json.loads(source.read_text())[mid]
with Ledger(db) as ledger:
 service=ConfirmationService(NotificationService(ledger,endpoint,{'muse':'cli_muse','codex':'cli_codex','hermes':'cli_hermes'},allowed_users={'ou_user_muse'}))
 for _ in range(50):
  result=service.record(key,'om_confirmation',API())
  if result is not None:
   print(json.dumps(result));break
  time.sleep(.01)
 else:raise RuntimeError('bounded retry exhausted')
'''
    args = [sys.executable,'-c',code,str(path),str(responses),key]
    processes = [subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for _ in range(2)]
    try:
        results=[]
        for process in processes:
            out,err=process.communicate(timeout=8)
            assert process.returncode == 0,err
            results.append(json.loads(out))
        assert results[0] == results[1]
        with services(path) as (ss,aa):
            assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM confirmation_decisions').fetchone()[0] == 1
            assert business_rows(aa[0]) == before
    finally:
        for process in processes:
            if process.poll() is None: process.kill();process.communicate(timeout=3)


def test_confirmation_does_not_modify_inflight_or_unknown_other_intents(tmp_path):
    with services(tmp_path/'state'/'db') as (ss,aa):
        key,api=confirmation_chain(ss[0],text='不同意')
        unknown=register(ss[0],api.responses['om_assignment'])
        attempting=register(ss[0],api.responses['om_assignment'],category='platform_denied',required_action='provide_scope')
        aa[0].ledger.db.execute("UPDATE notification_intents SET state='unknown',receipt='om_earlier' WHERE key=?",(unknown['key'],))
        aa[0].ledger.db.execute("UPDATE notification_intents SET state='attempting' WHERE key=?",(attempting['key'],))
        decision(ss[0]).record(key,'om_confirmation',api)
        assert ss[0].store.get(unknown['key'])['state'] == 'unknown'
        assert ss[0].store.get(unknown['key'])['receipt'] == 'om_earlier'
        assert ss[0].store.get(attempting['key'])['state'] == 'attempting'


def test_status_does_not_initialize_or_mutate_state(tmp_path):
    from collab_probe.confirmation_store import read_confirmation_status
    path = tmp_path/'state'/'db'
    assert read_confirmation_status(MUSE,path) == {'scope':MUSE.scope,'items':[]}
    assert not path.exists()
    with services(path) as (ss, aa):
        key, api = confirmation_chain(ss[0]); decision(ss[0]).record(key,'om_confirmation',api)
        before = list(aa[0].ledger.db.iterdump())
        assert read_confirmation_status(MUSE,path)['items'][0]['decision'] == 'confirmed'
        assert list(aa[0].ledger.db.iterdump()) == before
