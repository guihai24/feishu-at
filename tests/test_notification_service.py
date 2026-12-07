"""Authenticated request boundaries through the real SQLite service."""
import pytest

from collab_probe.ledger import LedgerError
from test_muse_adapter import QueryAPI
from notification_helpers import DISCLOSURE, business_rows, ordinary, register, services


class Transport:
    def __init__(self, fail=False):
        self.items = []
        self.fail = fail

    def send(self, item):
        self.items.append(item)
        if self.fail:
            raise TimeoutError('private provider response')
        return 'om_actual_notice'


def completed_report(adapter, sent=True):
    from hashlib import sha256
    digest = sha256(b'PRIVATE_PROTOCOL_REQUEST').hexdigest()
    prepared = adapter.prepare_acceptance('om_assignment', digest)
    adapter.activate_acceptance(prepared['token'], 'om_assignment', digest)
    adapter.report(prepared['token'], 'completed')
    if sent:
        from types import SimpleNamespace
        adapter.flush_one(SimpleNamespace(send=lambda request: 'om_actual_report'))


def test_concurrent_flush_sends_one_notification_and_carries_decision_information(tmp_path):
    # Catches two connections claiming/sending the same intent, or missing disclosure.
    from concurrent.futures import ThreadPoolExecutor
    with services(tmp_path / 's' / 'db', 2) as (ss, aa):
        register(ss[0])
        transport = Transport()
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda s: s.flush_one(transport), ss))
        assert len(transport.items) == 1
        import json
        post = json.loads(transport.items[0]['content'])['zh_cn']
        elements = [e for row in post['content'] for e in row]
        assert [e for e in elements if e['tag'] == 'at'] == [{'tag':'at','user_id':'ou_user_muse'}]
        text = ''.join(e.get('text','') for e in elements)
        assert all(term in text for term in ['核对接入状态', '只读配置摘要', '具体原因未提供', '风险判断', '核对平台'])
        assert 'PRIVATE_ORIGINAL_REQUEST' not in text and '正在执行' not in text
        assert [i['state'] for i in ss[0].store.items()] == ['sent']


def test_timeout_and_reopen_never_resend_unknown(tmp_path):
    path = tmp_path / 's' / 'db'
    transport = Transport(fail=True)
    with services(path) as (ss, aa):
        key = register(ss[0])['key']
        assert ss[0].flush_one(transport) == {'key':key, 'state':'unknown'}
    with services(path) as (ss, aa):
        register(ss[0])
        assert ss[0].flush_one(transport) is None
        assert ss[0].store.items()[0]['state'] == 'unknown'
        assert len(transport.items) == 1


@pytest.mark.parametrize('sent', [False, True])
def test_only_confirmed_report_delivery_suppresses_unattempted_notice(tmp_path, sent):
    from test_muse_api import response_for
    with services(tmp_path / 's' / 'db', protocol=True) as (ss, aa):
        register(ss[0], response_for(body='PRIVATE_PROTOCOL_REQUEST'))
        completed_report(aa[0], sent=sent)
        transport = Transport()
        ss[0].flush_one(transport)
        assert ss[0].store.items()[0]['state'] == ('obsolete' if sent else 'sent')
        assert len(transport.items) == (0 if sent else 1)


def test_terminal_committed_while_waiting_for_send_lock_is_rechecked(tmp_path):
    # Catches claiming before network serialization or holding DB during lock wait.
    from concurrent.futures import ThreadPoolExecutor
    import fcntl
    from test_muse_api import response_for
    with services(tmp_path / 's' / 'db', 2, protocol=True) as (ss, aa):
        register(ss[0], response_for(body='PRIVATE_PROTOCOL_REQUEST'))
        transport = Transport()
        with ss[0].network_lock():
            with ThreadPoolExecutor(max_workers=1) as pool:
                waiting = pool.submit(ss[1].flush_one, transport)
                completed_report(aa[0])
                # Use a non-blocking helper: busy must leave intent unattempted.
                assert waiting.result(timeout=5) is None
                assert ss[0].store.items()[0]['state'] == 'pending'
        assert ss[1].flush_one(transport) is None
        assert ss[0].store.items()[0]['state'] == 'obsolete'
        assert transport.items == []


def test_network_io_does_not_hold_database_transaction(tmp_path):
    with services(tmp_path / 's' / 'db', 2) as (ss, aa):
        register(ss[0])
        from types import SimpleNamespace
        def send(item):
            with aa[1].ledger.transaction():
                assert not aa[0].ledger.db.in_transaction
            return 'om_real'
        assert ss[0].flush_one(SimpleNamespace(send=send))['state'] == 'sent'


def test_interrupted_attempt_is_unknown_under_send_lock_and_never_retried(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        key = register(ss[0])['key']
        aa[0].ledger.db.execute("UPDATE notification_intents SET state='attempting' WHERE key=?", (key,))
    with services(tmp_path / 's' / 'db') as (ss, aa):
        transport = Transport()
        assert ss[0].flush_one(transport) is None
        assert ss[0].store.items()[0]['state'] == 'unknown'
        assert transport.items == []


@pytest.mark.parametrize('mutation', ['app', 'group', 'deleted', 'missing_deleted',
    'two_mentions', 'wrong_at', 'sender_type', 'foreign_user', 'foreign_peer'])
def test_invalid_source_never_registers_or_changes_business(tmp_path, mutation):
    # Catches trusting self-reported sender/target or incomplete official data.
    with services(tmp_path / 's' / 'db') as (ss, aa):
        r = ordinary()
        m = r['data']['items'][0]
        api = QueryAPI(r)
        if mutation == 'app': api.app_id = 'cli_foreign'
        elif mutation == 'group': m['chat_id'] = 'oc_foreign'
        elif mutation == 'deleted': m['deleted'] = True
        elif mutation == 'missing_deleted': m.pop('deleted')
        elif mutation == 'two_mentions': m['mentions'] *= 2
        elif mutation == 'wrong_at': m['body']['content'] = '{"text":"@_user_2 wrong"}'
        elif mutation == 'sender_type': m['sender']['sender_type'] = 'app'
        elif mutation == 'foreign_user': m['sender']['id'] = 'ou_foreign'
        elif mutation == 'foreign_peer': m['sender'] = dict(id='cli_foreign', id_type='app_id', sender_type='app')
        before = business_rows(aa[0])
        with pytest.raises(LedgerError):
            ss[0].register('om_assignment', api, **DISCLOSURE)
        assert ss[0].store.items() == []
        assert business_rows(aa[0]) == before


@pytest.mark.parametrize('changes', [dict(category='made_up'), dict(required_action='execute'),
    dict(purpose='x'*241), dict(reason='<at id=all>'), dict(risk='approved'),
    dict(risk_basis='sk-'+'s'*48)])
def test_unreviewable_disclosure_is_not_sent_or_persisted(tmp_path, changes):
    # Catches unbounded text, injected mentions or obvious credential material.
    with services(tmp_path / 's' / 'db') as (ss, aa):
        with pytest.raises(LedgerError):
            register(ss[0], **changes)
        assert ss[0].store.items() == []


@pytest.mark.parametrize('changes', [dict(purpose='PRIVATE_ORIGINAL_REQUEST'),
    dict(category='platform_denied',reason='password=plain-private-value'),
    dict(impact='secret: plain-private-value')])
def test_whole_request_echo_and_common_credentials_are_rejected(tmp_path,changes):
    # Catches accepting a whole blocked request or obvious secrets as disclosure.
    with services(tmp_path/'s'/'db') as (ss,aa):
        with pytest.raises(LedgerError): register(ss[0],**changes)
        assert ss[0].store.items()==[]


@pytest.mark.parametrize('kill_sender',[False,True])
def test_independent_processes_share_lock_and_dead_sender_is_not_retried(tmp_path,kill_sender):
    # Catches replacing flock by a thread-only lock or releasing before receipt.
    import json
    from pathlib import Path
    import subprocess
    import sys
    import time
    from collab_probe.notification_store import read_notification_status
    from notification_helpers import MUSE
    path=tmp_path/'s'/'db'
    with services(path) as (ss,aa): register(ss[0])
    code='''
import json,sys,time
from pathlib import Path
from collab_probe.ledger import Ledger
from collab_probe.notification_service import NotificationService
from collab_probe.roster import Endpoint
path,base=Path(sys.argv[1]),Path(sys.argv[2])
endpoint=Endpoint('muse','cli_muse','oc_team',{'muse':'ou_muse_in_muse','codex':'ou_codex_in_muse','hermes':'ou_hermes_in_muse'})
apps={'muse':'cli_muse','codex':'cli_codex','hermes':'cli_hermes'}
class Sender:
 def send(self,item):
  with (base/'calls').open('a') as h: h.write('send\\n');h.flush()
  (base/'ready').touch()
  until=time.monotonic()+10
  while not (base/'release').exists():
   if time.monotonic()>until: raise TimeoutError()
   time.sleep(.01)
  return 'om_real_process_notice'
with Ledger(path) as db:
 service=NotificationService(db,endpoint,apps,allowed_users={'ou_user_muse'})
 print(json.dumps(service.flush_one(Sender())))
'''
    args=[sys.executable,'-c',code,str(path),str(tmp_path)]
    first=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        deadline=time.monotonic()+5
        while not (tmp_path/'ready').exists():
            assert time.monotonic()<deadline and first.poll() is None
            time.sleep(.01)
        if kill_sender:
            first.kill();first.communicate(timeout=5)
        second=subprocess.run(args,capture_output=True,text=True,timeout=5)
        assert second.returncode==0,second.stderr
        assert json.loads(second.stdout) is None
        (tmp_path/'release').touch()
        if not kill_sender:
            out,err=first.communicate(timeout=5)
            assert first.returncode==0,err
            assert json.loads(out)['state']=='sent'
        assert (tmp_path/'calls').read_text().splitlines()==['send']
        assert read_notification_status(MUSE,path)['items'][0]['state']==('unknown' if kill_sender else 'sent')
    finally:
        if first.poll() is None:
            first.kill();first.communicate(timeout=5)
