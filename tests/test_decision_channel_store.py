"""Channel transitions on real SQLite; remote request GET alone is replaced."""
import importlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import pytest

from collab_probe.ledger import LedgerError
from notification_helpers import DISCLOSURE, MUSE, USER, business_rows, ordinary, services
from test_muse_adapter import QueryAPI


DISCLOSURE = DISCLOSURE | {'category': 'confirmation_required', 'required_action': 'confirm_current'}


def load_store():
    path = Path(__file__).resolve().parents[1] / 'collab_probe' / 'decision_channel_store.py'
    assert path.is_file(), 'decision channel store module required'
    return importlib.import_module('collab_probe.decision_channel_store')


def test_registration_has_two_independent_deliveries(tmp_path):
    # Catches duplicate registration creating another delivery family or UUID.
    module = load_store()
    with services(tmp_path / 's' / 'db', count=2) as (notifications, adapters):
        stores = [module.DecisionChannelStore(n.ledger, n.endpoint) for n in notifications]
        before = business_rows(adapters[0])
        snapshot = notifications[0].snapshot('om_assignment', QueryAPI(ordinary()))
        item = stores[0].register(snapshot, DISCLOSURE)
        assert stores[1].register(snapshot, item['disclosure']) == item
        dm, group = (stores[0].delivery(item['key'], c) for c in ('dm', 'group'))
        assert dm['uuid'] != group['uuid'] and dm['state'] == group['state'] == 'pending'
        assert business_rows(adapters[0]) == business_rows(adapters[1]) == before
        assert adapters[0].ledger.db.execute('SELECT COUNT(*) FROM notification_operations').fetchone()[0] == 0
        assert adapters[0].ledger.db.execute('SELECT COUNT(*) FROM notification_intents').fetchone()[0] == 0


def channel_setup(notifications):
    store = load_store().DecisionChannelStore(notifications.ledger, notifications.endpoint)
    snapshot = notifications.snapshot('om_assignment', QueryAPI(ordinary()))
    item = store.register(snapshot, DISCLOSURE)
    return store, snapshot, item


def evidence_for(store, item, *, channel='dm', choice='confirmed', confirmation='om_choice'):
    # This fixture represents already authenticated driver evidence, never an API.
    delivery = store.delivery(item['key'], channel)
    return dict(key=item['key'], message=item['snapshot']['message'], version=item['snapshot']['version'],
                disclosure_message=delivery['receipt'], user=USER, decision=choice,
                confirmation_message=confirmation, confirmed_at_ms=1002000,
                confirmation_digest='a' * 64, disclosure_at_ms=1001000,
                reply_root=delivery['receipt'], channel=channel)


def sent_delivery(notifications, store, item, channel='dm'):
    with notifications.network_lock() as acquired:
        assert acquired
        delivery = store.claim(item['key'], channel, '{"private":"披露内容"}')
        store.note_receipt(item['key'], channel, delivery['uuid'], 'om_notice_' + channel, 'oc_' + channel)
        return store.finish(item['key'], channel, delivery['uuid'], 'sent')


def legacy_rows(db):
    return {table: [tuple(r) for r in db.execute('SELECT * FROM ' + table)]
            for table in ('notification_operations', 'notification_intents')}


def seed_historical_legacy(notification, snapshot, key):
    """Model an already duplicated pre-guard DB; normal registration must forbid this."""
    from collab_probe.notification_store import OP_FIELDS, DISCLOSURE_FIELDS
    db = notification.ledger.db
    with notification.ledger.transaction():
        db.execute('INSERT INTO notification_operations VALUES (?,?,?,?,?,?,?,?,?,?)',
                   tuple(snapshot[k] for k in OP_FIELDS))
        db.execute('''INSERT INTO notification_intents
            (key,message,category,required_action,purpose,impact,reason,risk,risk_basis,state,
             created_at,attempted_at,receipt,error_type,content)
            VALUES (?,?,?,?,?,?,?,?,?,'sent',1,2,'om_notice_dm',NULL,'legacy-content')''',
            (key, snapshot['message']) + tuple(DISCLOSURE[k] for k in DISCLOSURE_FIELDS))
    return notification.store.get(key)


def test_registration_preserves_canonical_bytes_and_identity_across_restart(tmp_path):
    # Catches order-dependent keys, lossy JSON, renewed timestamps, or re-created UUIDs.
    from uuid import NAMESPACE_URL, uuid5
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        expected_key = str(uuid5(NAMESPACE_URL, 'fac-notice/1/' + MUSE.scope + '/' + snapshot['message'] +
                                '/' + snapshot['version'] + '/confirmation_required/confirm_current'))
        assert item['key'] == expected_key
        row = aa[0].ledger.db.execute('SELECT snapshot,disclosure FROM decision_channel_operations').fetchone()
        assert row['snapshot'] == json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
        assert '核对接入状态' in row['disclosure'] and ': ' not in row['disclosure']
        deliveries = [store.delivery(item['key'], c) for c in ('dm', 'group')]
        for d in deliveries:
            assert d['uuid'] == str(uuid5(NAMESPACE_URL, 'fac-channel/1/' + MUSE.scope + '/' + expected_key + '/' + d['channel']))
    with services(path) as (ss, aa):
        store = load_store().DecisionChannelStore(ss[0].ledger, MUSE)
        assert store.register(dict(reversed(list(snapshot.items()))), dict(reversed(list(DISCLOSURE.items())))) == item
        assert [store.delivery(item['key'], c) for c in ('dm', 'group')] == deliveries
        assert 'PRIVATE_ORIGINAL_REQUEST' not in '\n'.join(aa[0].ledger.db.iterdump())


@pytest.mark.parametrize('field', ['version', 'source', 'requester', 'target', 'task', 'parent', 'root', 'reply_parent', 'reply_root'])
def test_changed_snapshot_on_same_original_is_atomic_conflict(tmp_path, field):
    # Removing any immutable field comparison would permit rebinding that original request.
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            store.register(snapshot | {field: 'changed'}, DISCLOSURE)
        assert list(aa[0].ledger.db.iterdump()) == before


@pytest.mark.parametrize('field', ['category', 'required_action', 'purpose', 'impact', 'reason', 'risk', 'risk_basis'])
def test_changed_disclosure_cannot_reauthorize_same_original(tmp_path, field):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            store.register(snapshot, DISCLOSURE | {field: 'changed'})
        assert list(aa[0].ledger.db.iterdump()) == before


def test_new_original_gets_independent_pending_deliveries(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        second = store.register(snapshot | {'message': 'om_another'}, DISCLOSURE)
        assert second['key'] != item['key']
        assert store.delivery(second['key'], 'dm')['state'] == 'pending'


def test_foreign_scope_never_initializes_channel_schema(tmp_path):
    from dataclasses import replace
    with services(tmp_path / 's' / 'db') as (ss, aa):
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            load_store().DecisionChannelStore(ss[0].ledger, replace(MUSE, chat_id='oc_foreign'))
        assert list(aa[0].ledger.db.iterdump()) == before


def test_channel_owned_original_cannot_register_legacy_full_disclosure(tmp_path):
    with services(tmp_path / 's' / 'db', 2) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        before = legacy_rows(aa[0].ledger.db)
        with pytest.raises(LedgerError):
            ss[1].store.register(snapshot, DISCLOSURE)
        assert legacy_rows(aa[0].ledger.db) == before
        assert store.legacy(item['key']) is None


def test_legacy_ownership_preserves_old_rows_and_detects_changed_disclosure(tmp_path):
    module = load_store()
    with services(tmp_path / 's' / 'db') as (ss, aa):
        snapshot = ss[0].snapshot('om_assignment', QueryAPI(ordinary()))
        old = ss[0].store.register(snapshot, DISCLOSURE)
        before = legacy_rows(aa[0].ledger.db)
        store = module.DecisionChannelStore(ss[0].ledger, MUSE)
        assert store.legacy(old['key']) == ss[0].store.get(old['key'])
        with pytest.raises(module.LegacyChannelOperation):
            store.register(snapshot, DISCLOSURE)
        with pytest.raises(LedgerError) as conflict:
            store.register(snapshot, DISCLOSURE | {'purpose': '不同披露'})
        assert not isinstance(conflict.value, module.LegacyChannelOperation)
        with pytest.raises(LedgerError) as conflict:
            store.register(snapshot | {'version': 'changed'}, DISCLOSURE)
        assert not isinstance(conflict.value, module.LegacyChannelOperation)
        assert legacy_rows(aa[0].ledger.db) == before
        assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM decision_channel_operations').fetchone()[0] == 0


def test_claim_persists_bytes_and_independent_outcomes_before_network(tmp_path):
    with services(tmp_path / 's' / 'db', 2) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        other = load_store().DecisionChannelStore(ss[1].ledger, MUSE)
        with ss[0].network_lock() as acquired:
            assert acquired
            dm = store.claim(item['key'], 'dm', '私密 exact bytes')
            persisted = other.delivery(item['key'], 'dm')
            assert persisted == dm
            assert persisted['content'] == '私密 exact bytes' and persisted['attempted_at'] > 0
            assert persisted['state'] == 'attempting'
            store.note_receipt(item['key'], 'dm', dm['uuid'], 'om_receipt', 'oc_private')
            result = store.finish(item['key'], 'dm', dm['uuid'], 'sent')
            assert result['state'] == 'sent' and result['receipt'] == 'om_receipt'
            group = store.claim(item['key'], 'group', '固定状态')
            assert group['receipt'] is None and group['content'] == '固定状态'
            rejected = store.finish(item['key'], 'group', group['uuid'], 'rejected', error_type='ProviderRejected')
            assert rejected['state'] == 'rejected'
        assert store.delivery(item['key'], 'dm')['state'] == 'sent'


def test_interrupted_attempt_becomes_unknown_and_never_replays_content(tmp_path):
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        with ss[0].network_lock():
            dm = store.claim(item['key'], 'dm', 'first immutable bytes')
            store.note_receipt(item['key'], 'dm', dm['uuid'], 'om_possible', 'oc_dm')
    with services(path) as (ss, aa):
        store = load_store().DecisionChannelStore(ss[0].ledger, MUSE)
        with ss[0].network_lock():
            assert store.claim(item['key'], 'dm', 'changed bytes') is None
            unknown = store.delivery(item['key'], 'dm')
            assert unknown['state'] == 'unknown' and unknown['error_type'] == 'Interrupted'
            assert unknown['content'] == 'first immutable bytes' and unknown['uuid'] == dm['uuid']
            assert unknown['receipt'] == 'om_possible'
            assert store.finish(item['key'], 'dm', dm['uuid'], 'sent')['state'] == 'sent'
            assert store.claim(item['key'], 'dm', 'resend') is None


@pytest.mark.parametrize('receipt,chat_id', [('bad', 'oc_dm'), ('om_', 'oc_dm'), ('om_id', 'bad'), ('om_id', 'oc_'), (None, 'oc_dm')])
def test_invalid_official_receipt_cannot_change_attempt(tmp_path, receipt, chat_id):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        with ss[0].network_lock():
            dm = store.claim(item['key'], 'dm', 'bytes')
            with pytest.raises(LedgerError):
                store.note_receipt(item['key'], 'dm', dm['uuid'], receipt, chat_id)
            assert store.delivery(item['key'], 'dm') == dm


def test_receipt_uuid_channel_state_and_receipt_immutability_are_enforced(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        pending = store.delivery(item['key'], 'dm')
        with pytest.raises(LedgerError):
            store.note_receipt(item['key'], 'dm', pending['uuid'], 'om_one', 'oc_one')
        with ss[0].network_lock():
            dm = store.claim(item['key'], 'dm', 'bytes')
            for channel, uuid in [('email', dm['uuid']), ('group', dm['uuid']), ('dm', 'bad')]:
                with pytest.raises(LedgerError):
                    store.note_receipt(item['key'], channel, uuid, 'om_one', 'oc_one')
            store.note_receipt(item['key'], 'dm', dm['uuid'], 'om_one', 'oc_one')
            store.note_receipt(item['key'], 'dm', dm['uuid'], 'om_one', 'oc_one')
            with pytest.raises(LedgerError):
                store.note_receipt(item['key'], 'dm', dm['uuid'], 'om_edited', 'oc_one')
            sent = store.finish(item['key'], 'dm', dm['uuid'], 'sent')
            with pytest.raises(LedgerError):
                store.finish(item['key'], 'dm', dm['uuid'], 'unknown', error_type='Changed')
            assert store.delivery(item['key'], 'dm') == sent


@pytest.mark.parametrize('state,uuid,channel', [('sent', None, 'dm'), ('invalid', None, 'dm'),
    ('pending', None, 'dm'), ('unknown', 'bad', 'dm'), ('unknown', None, 'group'), ('unknown', None, 'email')])
def test_finish_rejects_missing_receipt_or_invalid_outcome(tmp_path, state, uuid, channel):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        with ss[0].network_lock():
            dm = store.claim(item['key'], 'dm', 'bytes')
            before = list(aa[0].ledger.db.iterdump())
            with pytest.raises(LedgerError):
                store.finish(item['key'], channel, uuid or dm['uuid'], state)
            assert list(aa[0].ledger.db.iterdump()) == before


def test_decision_is_durable_public_and_obsoletes_only_pending(tmp_path):
    path = tmp_path / 's' / 'db'
    with services(path, 2) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent = sent_delivery(ss[0], store, item)
        before = business_rows(aa[0])
        evidence = evidence_for(store, item)
        first = store.record(evidence)
        assert first == {'key': item['key'], 'message': 'om_assignment', 'disclosure_message': 'om_notice_dm',
                         'user': USER, 'decision': 'confirmed', 'confirmation_message': 'om_choice',
                         'confirmed_at_ms': 1002000, 'channel': 'dm', 'host_acceptance': 'unsupported'}
        other = load_store().DecisionChannelStore(ss[1].ledger, MUSE)
        assert other.record(evidence) == first
        assert other.decision(item['key']) == evidence
        assert other.delivery(item['key'], 'group')['state'] == 'obsolete'
        assert other.delivery(item['key'], 'dm') == sent
        assert business_rows(aa[0]) == before
    with services(path) as (ss, aa):
        store = load_store().DecisionChannelStore(ss[0].ledger, MUSE)
        assert store.record(evidence) == first and store.decision(item['key']) == evidence


@pytest.mark.parametrize('other_state', ['sent', 'attempting', 'unknown'])
def test_decision_preserves_other_attempted_channel(tmp_path, other_state):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        with ss[0].network_lock():
            group = store.claim(item['key'], 'group', 'status')
            if other_state == 'sent':
                store.note_receipt(item['key'], 'group', group['uuid'], 'om_notice_group', 'oc_team')
                store.finish(item['key'], 'group', group['uuid'], 'sent')
            elif other_state == 'unknown':
                store.finish(item['key'], 'group', group['uuid'], 'unknown', error_type='Timeout')
        before = store.delivery(item['key'], 'group')
        store.record(evidence_for(store, item, choice='declined'))
        assert store.delivery(item['key'], 'group') == before


@pytest.mark.parametrize('field,value', [('decision', 'declined'), ('channel', 'group'), ('confirmation_digest', 'b' * 64),
    ('confirmed_at_ms', 1003000), ('confirmation_message', 'om_second'), ('user', 'ou_someone'),
    ('version', 'edited'), ('message', 'om_edited'), ('disclosure_message', 'om_edited'), ('reply_root', 'om_edited')])
def test_conflicting_or_edited_evidence_cannot_replace_first_decision(tmp_path, field, value):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        evidence = evidence_for(store, item)
        store.record(evidence)
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            store.record(evidence | {field: value})
        assert list(aa[0].ledger.db.iterdump()) == before


def test_confirmation_message_is_unique_across_operations(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        store.record(evidence_for(store, item))
        second = store.register(snapshot | {'message': 'om_another'}, DISCLOSURE)
        sent_delivery(ss[0], store, second)
        with pytest.raises(LedgerError):
            store.record(evidence_for(store, second))
        assert store.decision(second['key']) is None
        assert store.delivery(second['key'], 'group')['state'] == 'pending'


@pytest.mark.parametrize('first', ['legacy', 'channel'])
def test_cross_table_first_decision_guard_preserves_exactly_one_row(tmp_path, first):
    from collab_probe.confirmation_store import ConfirmationStore
    module = load_store()
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        legacy_item = seed_historical_legacy(ss[0], snapshot, item['key'])
        legacy = ConfirmationStore(ss[0])
        evidence = evidence_for(store, item)
        old_evidence = {k: v for k, v in evidence.items() if k != 'channel'}
        if first == 'legacy':
            legacy.record(old_evidence, snapshot, legacy_item)
            with pytest.raises(module.LegacyChannelDecision):
                store.record(evidence)
        else:
            store.record(evidence)
            with pytest.raises(LedgerError, match='channel decision already recorded'):
                legacy.record(old_evidence, snapshot, legacy_item)
        count = sum(aa[0].ledger.db.execute('SELECT COUNT(*) FROM ' + t + ' WHERE key=?', (item['key'],)).fetchone()[0]
                    for t in ('confirmation_decisions', 'decision_channel_decisions'))
        assert count == 1


def test_readonly_missing_database_and_tables_do_not_create_or_disclose(tmp_path):
    module = load_store()
    missing = tmp_path / 'absent' / 'db'
    assert module.read_channel_status(MUSE, missing) == {'scope': MUSE.scope, 'items': []}
    assert not missing.parent.exists()
    empty = tmp_path / 'empty'
    with sqlite3.connect(empty):
        pass
    original_bytes = empty.read_bytes()
    assert module.read_channel_status(MUSE, empty) == {'scope': MUSE.scope, 'items': []}
    assert empty.read_bytes() == original_bytes
    with services(tmp_path / 's' / 'db') as (ss, aa):
        before = list(aa[0].ledger.db.iterdump())
        assert module.read_channel_status(MUSE, tmp_path / 's' / 'db')['items'] == []
        assert list(aa[0].ledger.db.iterdump()) == before
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        public = store.record(evidence_for(store, item))
        before = list(aa[0].ledger.db.iterdump())
        status = module.read_channel_status(MUSE, tmp_path / 's' / 'db')
        assert status['scope'] == MUSE.scope and len(status['items']) == 1
        assert public.items() <= status['items'][0].items()
        encoded = json.dumps(status)
        for private in ('snapshot', 'disclosure"', 'content', 'risk_basis', 'private', 'purpose', 'version', 'digest'):
            assert private not in encoded
        assert list(aa[0].ledger.db.iterdump()) == before


@pytest.mark.parametrize('error_type', ['private request text', 'purpose: delete files', 'RuntimeError\nsecret', 'x' * 200])
def test_error_type_cannot_leak_private_error_text(tmp_path, error_type):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        with ss[0].network_lock():
            dm = store.claim(item['key'], 'dm', 'bytes')
            before = list(aa[0].ledger.db.iterdump())
            with pytest.raises(LedgerError):
                store.finish(item['key'], 'dm', dm['uuid'], 'unknown', error_type=error_type)
            assert list(aa[0].ledger.db.iterdump()) == before


def test_registration_rechecks_scope_before_mutating_existing_store(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        aa[0].ledger.db.execute("UPDATE runtime_identity SET scope='cli_foreign:oc_team'")
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            store.register(snapshot | {'message': 'om_new'}, DISCLOSURE)
        assert list(aa[0].ledger.db.iterdump()) == before


@pytest.mark.parametrize('field,value', [('decision', 'execute'), ('confirmation_message', 'om_'),
    ('confirmed_at_ms', 0), ('confirmed_at_ms', 1000000), ('disclosure_at_ms', -1),
    ('confirmation_digest', 'not-a-digest'), ('reply_root', 'not-official')])
def test_invalid_first_decision_evidence_never_enters_database(tmp_path, field, value):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            store.record(evidence_for(store, item) | {field: value})
        assert store.decision(item['key']) is None
        assert list(aa[0].ledger.db.iterdump()) == before


def test_readonly_scope_symlink_and_partial_schema_do_not_mutate(tmp_path):
    from dataclasses import replace
    module = load_store()
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            module.read_channel_status(replace(MUSE, chat_id='oc_wrong'), path)
        assert list(aa[0].ledger.db.iterdump()) == before
        aa[0].ledger.db.execute('DROP TABLE decision_channel_decisions')
        before = list(aa[0].ledger.db.iterdump())
        assert module.read_channel_status(MUSE, path) == {'scope': MUSE.scope, 'items': []}
        assert list(aa[0].ledger.db.iterdump()) == before
    link = tmp_path / 'link'
    link.symlink_to(path)
    with pytest.raises(LedgerError):
        module.read_channel_status(MUSE, link)


CHILD_CODE = '''
import json,sys,time,os
from pathlib import Path
sys.path.insert(0,str(Path.cwd()/'tests'))
from notification_helpers import services, MUSE
from collab_probe.decision_channel_store import DecisionChannelStore
from collab_probe.confirmation_store import ConfirmationStore
from collab_probe.ledger import LedgerError
path,payload,ready,gate,mode=sys.argv[1:]
data=json.loads(Path(payload).read_text())
with services(Path(path)) as (ss,aa):
 store=DecisionChannelStore(ss[0].ledger,MUSE)
 legacy=ConfirmationStore(ss[0]) if mode=='legacy_decision' else None
 Path(ready).touch()
 deadline=time.monotonic()+6
 while not Path(gate).exists():
  if time.monotonic()>deadline:raise RuntimeError('gate timeout')
  time.sleep(.005)
 try:
  if mode=='channel_register':result=store.register(data['snapshot'],data['disclosure'])
  elif mode=='legacy_register':result=ss[0].store.register(data['snapshot'],data['disclosure'])
  elif mode=='channel_decision':result=store.record(data['evidence'])
  elif mode=='opposite_decision':result=store.record(data['other'])
  elif mode=='legacy_decision':
   evidence={k:v for k,v in data['evidence'].items() if k!='channel'}
   result=legacy.record(evidence,data['snapshot'],ss[0].store.get(evidence['key']))
  elif mode=='interrupt':
   with ss[0].network_lock() as acquired:
    if not acquired:raise RuntimeError('lock unavailable')
    key=data['key']
    claimed=store.claim(key,'dm','interrupted child bytes')
    store.note_receipt(key,'dm',claimed['uuid'],'om_child_possible','oc_child_dm')
    os._exit(0)
  print(json.dumps({'ok':True,'result':result}))
 except LedgerError as exc:
  print(json.dumps({'ok':False,'error_type':type(exc).__name__}))
'''


def run_children(tmp_path, db_path, payload, modes):
    """Two independent Python processes start together after durable setup."""
    source = tmp_path / 'payload.json'
    source.write_text(json.dumps(payload))
    gate = tmp_path / 'go'
    ready_paths = [tmp_path / ('ready_' + str(i)) for i in range(len(modes))]
    processes = [subprocess.Popen([sys.executable, '-c', CHILD_CODE, str(db_path), str(source),
                                   str(ready), str(gate), mode],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                 for mode, ready in zip(modes, ready_paths)]
    try:
        deadline = time.monotonic() + 7
        while not all(path.exists() for path in ready_paths):
            assert time.monotonic() < deadline, 'child initialization timeout'
            assert all(p.poll() is None for p in processes), 'child failed before gate'
            time.sleep(.005)
        gate.touch()
        results = []
        for process in processes:
            out, err = process.communicate(timeout=8)
            assert process.returncode == 0, err
            assert err == ''
            results.append(json.loads(out) if out else None)
        return results
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=3)


def test_two_processes_register_same_immutable_delivery_family(tmp_path):
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        snapshot = ss[0].snapshot('om_assignment', QueryAPI(ordinary()))
        before = business_rows(aa[0])
    results = run_children(tmp_path, path, dict(snapshot=snapshot, disclosure=DISCLOSURE),
                           ['channel_register', 'channel_register'])
    assert results[0] == results[1] and results[0]['ok']
    with services(path) as (ss, aa):
        assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM decision_channel_operations').fetchone()[0] == 1
        assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM decision_channel_deliveries').fetchone()[0] == 2
        assert business_rows(aa[0]) == before


def test_two_processes_race_old_and_new_registration_with_one_owner(tmp_path):
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        snapshot = ss[0].snapshot('om_assignment', QueryAPI(ordinary()))
        before = business_rows(aa[0])
    results = run_children(tmp_path, path, dict(snapshot=snapshot, disclosure=DISCLOSURE),
                           ['channel_register', 'legacy_register'])
    assert sorted(result['ok'] for result in results) == [False, True]
    with services(path) as (ss, aa):
        new = aa[0].ledger.db.execute('SELECT COUNT(*) FROM decision_channel_operations').fetchone()[0]
        old = aa[0].ledger.db.execute('SELECT COUNT(*) FROM notification_operations').fetchone()[0]
        assert new + old == 1
        assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM decision_channel_deliveries').fetchone()[0] == new * 2
        assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM notification_intents').fetchone()[0] == old
        assert business_rows(aa[0]) == before


@pytest.mark.parametrize('modes', [['channel_decision', 'channel_decision'], ['channel_decision', 'legacy_decision']])
def test_two_processes_record_one_first_decision(tmp_path, modes):
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        if 'legacy_decision' in modes:
            seed_historical_legacy(ss[0], snapshot, item['key'])
        from collab_probe.confirmation_store import ConfirmationStore
        ConfirmationStore(ss[0])
        evidence = evidence_for(store, item)
        before = business_rows(aa[0])
    results = run_children(tmp_path, path, dict(snapshot=snapshot, evidence=evidence), modes)
    if 'legacy_decision' in modes:
        assert sorted(result['ok'] for result in results) == [False, True]
    else:
        assert results[0] == results[1] and results[0]['ok']
    with services(path) as (ss, aa):
        count = sum(aa[0].ledger.db.execute('SELECT COUNT(*) FROM ' + table + ' WHERE key=?', (item['key'],)).fetchone()[0]
                    for table in ('confirmation_decisions', 'decision_channel_decisions'))
        assert count == 1 and business_rows(aa[0]) == before


def test_process_death_after_possible_receipt_preserves_unknown_without_resend(tmp_path):
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
    assert run_children(tmp_path, path, dict(key=item['key']), ['interrupt']) == [None]
    with services(path) as (ss, aa):
        store = load_store().DecisionChannelStore(ss[0].ledger, MUSE)
        attempting = store.delivery(item['key'], 'dm')
        assert attempting['state'] == 'attempting' and attempting['receipt'] == 'om_child_possible'
        with ss[0].network_lock():
            assert store.claim(item['key'], 'dm', 'replay') is None
        unknown = store.delivery(item['key'], 'dm')
        assert unknown['state'] == 'unknown' and unknown['content'] == 'interrupted child bytes'
        assert unknown['uuid'] == attempting['uuid'] and unknown['chat_id'] == 'oc_child_dm'


@pytest.mark.parametrize('change', ['missing', 'extra'])
def test_incomplete_or_extra_evidence_cannot_change_recorded_shape(tmp_path, change):
    # Catches accepting a dict that cannot later equal its persisted evidence.
    with services(tmp_path / 's' / 'db') as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item)
        evidence = evidence_for(store, item)
        if change == 'missing':
            evidence.pop('confirmation_digest')
        else:
            evidence['private_reply'] = 'do not retain this text'
        before = list(aa[0].ledger.db.iterdump())
        with pytest.raises(LedgerError):
            store.record(evidence)
        assert list(aa[0].ledger.db.iterdump()) == before


def test_two_processes_race_opposite_channel_choices_without_overwriting_first(tmp_path):
    path = tmp_path / 's' / 'db'
    with services(path) as (ss, aa):
        store, snapshot, item = channel_setup(ss[0])
        sent_delivery(ss[0], store, item, 'dm')
        sent_delivery(ss[0], store, item, 'group')
        evidence = evidence_for(store, item)
        other = evidence_for(store, item, channel='group', choice='declined', confirmation='om_other_choice')
        before = business_rows(aa[0])
    results = run_children(tmp_path, path, dict(evidence=evidence, other=other),
                           ['channel_decision', 'opposite_decision'])
    assert sorted(result['ok'] for result in results) == [False, True]
    winner = next(result['result'] for result in results if result['ok'])
    with services(path) as (ss, aa):
        store = load_store().DecisionChannelStore(ss[0].ledger, MUSE)
        assert store.decision(item['key']) == (evidence if winner['decision'] == 'confirmed' else other)
        assert aa[0].ledger.db.execute('SELECT COUNT(*) FROM decision_channel_decisions').fetchone()[0] == 1
        assert business_rows(aa[0]) == before
        assert all(store.delivery(item['key'], c)['state'] == 'sent' for c in ('dm', 'group'))
