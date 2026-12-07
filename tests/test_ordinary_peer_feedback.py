"""Ordinary peer receipt behavior through the real adapter and SQLite outbox."""
from concurrent.futures import ThreadPoolExecutor
import json

import pytest

from collab_probe.protocol import MAX_BYTES, PREFIX
from test_muse_adapter import QueryAPI, adapter, intake
from test_muse_api import response_for


def ordinary_peer(sender='codex', kind='post', localized=False):
    response = response_for(sender=sender)
    item = response['data']['items'][0]
    item['msg_type'] = kind
    if kind == 'text':
        content = {'text': '@_user_1 ordinary peer message'}
    else:
        content = {'title': 'Ordinary receipt', 'content': [
            [{'tag': 'at', 'user_id': '@_user_1'}],
            [{'tag': 'text', 'text': 'PRIVATE ORDINARY CONTENT'}],
        ]}
        if localized:
            content = {'zh_cn': content}
    item['body']['content'] = json.dumps(content)
    return response


def assert_no_business(a):
    assert a.status()['tasks'] == []
    assert a.ledger.jobs() == []
    assert a.ledger.outgoing() == []
    for table in ('receipts', 'muse_children', 'muse_preparations'):
        assert a.ledger.db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] == 0


@pytest.mark.parametrize('sender', ['codex', 'hermes'])
@pytest.mark.parametrize('kind,localized', [('text', False), ('post', False), ('post', True)])
def test_ordinary_peer_gets_only_ok_without_human_allowlist_or_task(tmp_path, sender, kind, localized):
    # Catches dropping the ordinary app branch or converting a receipt to a task.
    with adapter(tmp_path / 'db', feedback_enabled=True, acceptance_enabled=True) as a:
        assert a.ingest('om_assignment', QueryAPI(ordinary_peer(sender, kind, localized))) == 'ordinary'
        assert [(i['message_id'], i['emoji'], i['task'], i['root'], i['target'])
                for i in a.ledger.feedback.items()] == [('om_assignment', 'OK', None, None, None)]
        receipt = dict(a.ledger.db.execute('SELECT * FROM feedback_receipts').fetchone())
        assert receipt['source'] == 'ordinary_peer'
        assert receipt['agent'] == sender
        assert receipt['target'] is None
        assert_no_business(a)
        assert 'PRIVATE ORDINARY CONTENT' not in '\n'.join(a.ledger.db.iterdump())


def test_duplicate_and_reopen_preserve_one_unknown_peer_receipt(tmp_path):
    # Catches re-registering an uncertain receipt as a fresh send on restart.
    path = tmp_path / 'db'
    api = QueryAPI(ordinary_peer())
    with adapter(path, feedback_enabled=True, acceptance_enabled=True) as a:
        a.ingest('om_assignment', api)
        a.ingest('om_assignment', api)
        assert len(a.ledger.feedback.items()) == 1
        item = a.ledger.feedback.claim_one()
        a.ledger.feedback.unknown(item['key'])
    with adapter(path, feedback_enabled=True, acceptance_enabled=True) as a:
        a.ingest('om_assignment', api)
        assert [(i['emoji'], i['state']) for i in a.ledger.feedback.items()] == [('OK', 'unknown')]
        assert a.ledger.feedback.claim_one() is None
        assert_no_business(a)


def test_concurrent_peer_delivery_has_one_durable_receipt(tmp_path):
    # Catches an application-level check-then-insert duplicate across connections.
    path = tmp_path / 'db'
    api = QueryAPI(ordinary_peer())
    with adapter(path, feedback_enabled=True, acceptance_enabled=True) as a, adapter(
            path, feedback_enabled=True, acceptance_enabled=True) as b:
        with ThreadPoolExecutor(max_workers=2) as pool:
            assert list(pool.map(lambda x: x.ingest('om_assignment', api), [a, b])) == ['ordinary', 'ordinary']
        assert len(a.ledger.feedback.items()) == 1
        assert_no_business(a)


@pytest.mark.parametrize('mutation', [
    'foreign_app', 'self', 'user_claim', 'wrong_id_type', 'deleted', 'no_deleted',
    'foreign_group', 'two_mentions', 'no_mentions', 'foreign_target', 'foreign_target_type',
    'no_key', 'wrong_at', 'two_ats', 'text_no_key', 'text_two_keys', 'control',
    'oversize', 'file', 'malformed_json',
])
def test_unverified_or_control_peer_message_never_gets_ordinary_ok(tmp_path, mutation):
    # Catches relaxing app provenance, native mention, content, or deletion checks.
    response = ordinary_peer()
    item = response['data']['items'][0]
    if mutation == 'foreign_app': item['sender']['id'] = 'cli_foreign'
    elif mutation == 'self': item['sender']['id'] = 'cli_muse'
    elif mutation == 'user_claim': item['sender']['sender_type'] = 'user'
    elif mutation == 'wrong_id_type': item['sender']['id_type'] = 'open_id'
    elif mutation == 'deleted': item['deleted'] = True
    elif mutation == 'no_deleted': item.pop('deleted')
    elif mutation == 'foreign_group': item['chat_id'] = 'oc_other'
    elif mutation == 'two_mentions': item['mentions'] *= 2
    elif mutation == 'no_mentions': item.pop('mentions')
    elif mutation == 'foreign_target': item['mentions'][0]['id'] = 'ou_muse_in_codex'
    elif mutation == 'foreign_target_type': item['mentions'][0]['id_type'] = 'app_id'
    elif mutation == 'no_key': item['mentions'][0]['key'] = ''
    elif mutation == 'wrong_at': item['body']['content'] = item['body']['content'].replace('@_user_1', '@_user_2')
    elif mutation == 'two_ats':
        content = json.loads(item['body']['content'])
        content['content'][0] *= 2
        item['body']['content'] = json.dumps(content)
    elif mutation in ('text_no_key', 'text_two_keys'):
        item['msg_type'] = 'text'
        item['body']['content'] = json.dumps({'text': 'hello' if mutation == 'text_no_key' else '@_user_1 @_user_1 hello'})
    elif mutation == 'control': item['body']['content'] = json.dumps({'text': PREFIX + 'bad control'})
    elif mutation == 'oversize': item['body']['content'] = json.dumps({'text': 'x' * (MAX_BYTES + 1)})
    elif mutation == 'file': item['msg_type'] = 'file'
    elif mutation == 'malformed_json': item['body']['content'] = '{bad json'
    with adapter(tmp_path / 'db', feedback_enabled=True, acceptance_enabled=True) as a:
        assert a.ingest('om_assignment', QueryAPI(response)) in {'ordinary', 'quarantined'}
        assert a.ledger.feedback.items() == []
        assert_no_business(a)


def test_disabled_peer_feedback_and_existing_protocol_behavior(tmp_path):
    # Catches emitting feedback when disabled or stealing protocol messages.
    with adapter(tmp_path / 'off', acceptance_enabled=True) as a:
        assert a.ingest('om_assignment', QueryAPI(ordinary_peer())) == 'ordinary'
        assert a.ledger.feedback is None
        assert_no_business(a)
    with adapter(tmp_path / 'protocol', feedback_enabled=True, acceptance_enabled=True) as a:
        assert intake(a) == 'consumed'
        assert len(a.ledger.feedback.items()) == 1
        assert a.ledger.feedback.items()[0]['emoji'] == 'OK'
        assert a.ledger.feedback.items()[0]['task'] == 'assignment'
        assert a.ledger.db.execute('SELECT source FROM feedback_receipts').fetchone()[0] == 'dispatch'


def test_changed_peer_cannot_rebind_existing_message_receipt(tmp_path):
    # Catches allowing a conflicting sender snapshot to replace prior provenance.
    with adapter(tmp_path / 'db', feedback_enabled=True, acceptance_enabled=True) as a:
        a.ingest('om_assignment', QueryAPI(ordinary_peer('codex')))
        a.ingest('om_assignment', QueryAPI(ordinary_peer('hermes')))
        assert len(a.ledger.feedback.items()) == 1
        assert a.ledger.db.execute('SELECT agent FROM feedback_receipts').fetchone()[0] == 'codex'
        assert_no_business(a)


def test_peer_feedback_failure_does_not_upgrade_or_fail_ordinary_ingress(tmp_path, monkeypatch):
    # Catches propagating optional feedback failure into business admission.
    with adapter(tmp_path / 'db', feedback_enabled=True, acceptance_enabled=True) as a:
        def fail(*args):
            raise RuntimeError('feedback unavailable')
        monkeypatch.setattr(a.ledger.feedback, 'register_ordinary_peer', fail, raising=False)
        assert a.ingest('om_assignment', QueryAPI(ordinary_peer())) == 'ordinary'
        assert a.ledger.feedback.items() == []
        assert_no_business(a)
