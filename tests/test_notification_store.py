"""Durable notification identity, never business admission."""
from concurrent.futures import ThreadPoolExecutor
import json
import pytest

from collab_probe.ledger import LedgerError
from test_muse_api import response_for
from notification_helpers import DISCLOSURE, MUSE, business_rows, ordinary, register, services


def test_two_connections_and_reopen_keep_one_intent_and_first_disclosure(tmp_path):
    # Catches check-then-insert duplicates and using wording as a version.
    path = tmp_path / 'state' / 'muse.db'
    with services(path, 2) as (ss, aa):
        before = business_rows(aa[0])
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda s: register(s), ss))
        assert results[0]['key'] == results[1]['key']
        assert len(ss[0].store.items()) == 1
        register(ss[1], purpose='另一种措辞')
        assert ss[0].store.items()[0]['purpose'] == '核对接入状态'
        assert business_rows(aa[0]) == before
        assert 'PRIVATE_ORIGINAL_REQUEST' not in '\n'.join(aa[0].ledger.db.iterdump())
    with services(path) as (ss, aa):
        assert register(ss[0])['key'] == results[0]['key']
        assert [i['state'] for i in ss[0].store.items()] == ['pending']


@pytest.mark.parametrize('change', ['body', 'sender', 'reply'])
def test_same_original_id_cannot_change_operation_version(tmp_path, change):
    # Catches rebinding an accepted operation under the same official ID.
    with services(tmp_path / 's' / 'db') as (ss, aa):
        register(ss[0])
        r = ordinary('codex' if change == 'sender' else 'user')
        m = r['data']['items'][0]
        if change == 'body':
            m['body']['content'] = json.dumps({'text': '@_user_1 CHANGED_SCOPE'})
        elif change == 'reply':
            m['parent_id'] = 'om_other_request'
        with pytest.raises(LedgerError):
            register(ss[0], r)
        assert len(ss[0].store.items()) == 1


def test_new_real_request_has_its_own_notification(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        first = register(ss[0])
        r = ordinary()
        r['data']['items'][0]['message_id'] = 'om_new_request'
        from test_muse_adapter import QueryAPI
        second = ss[0].register('om_new_request', QueryAPI(r), **DISCLOSURE)
        assert first['key'] != second['key']
        assert len(ss[0].store.items()) == 2


def test_protocol_notifies_direct_peer_without_mutating_acceptance(tmp_path):
    with services(tmp_path / 's' / 'db', protocol=True) as (ss, aa):
        before = business_rows(aa[0])
        i = register(ss[0], response_for(body='PRIVATE_PROTOCOL_REQUEST'))
        assert (i['source'], i['target'], i['task'], i['root']) == (
            'dispatch', 'ou_codex_in_muse', 'assignment', 'root')
        assert business_rows(aa[0]) == before


def test_protocol_requires_existing_authenticated_receipt(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        with pytest.raises(LedgerError):
            register(ss[0], response_for())
        assert ss[0].store.items() == []


def test_ordinary_peer_only_notifies_peer_and_cannot_inherit_human(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        i = register(ss[0], ordinary('codex'))
        assert (i['source'], i['target'], i['task'], i['root']) == (
            'ordinary_peer', 'ou_codex_in_muse', None, None)
        assert all(not rows for rows in business_rows(aa[0]).values())
