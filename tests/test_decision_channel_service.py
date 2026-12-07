"""Official chains establish one durable human choice, never host approval."""
from copy import deepcopy
import json

import pytest

from collab_probe.ledger import LedgerError
from decision_channel_helpers import PRIVATE, channel_services, delivered, reply, service_class
from notification_helpers import MUSE, USER, business_rows, ordinary, register, services
from test_muse_adapter import QueryAPI


def test_same_operation_dm_then_group_reuses_first_choice(tmp_path):
    # A second channel must not create a second decision or overwrite first evidence.
    with channel_services(tmp_path) as (service, api, key):
        first = service.record(key, 'om_dm_reply', api)
        again = service.record(key, 'om_group_reply', api)
        assert first == again and first['decision'] == 'confirmed'
        assert first['host_acceptance'] == 'unsupported'
        assert first['channel'] == 'dm'
        assert service.store.ledger.db.execute('SELECT count(*) FROM decision_channel_decisions').fetchone()[0] == 1
        assert service.check(key, api) == first


def test_registration_keeps_private_disclosure_out_of_group_and_business_rows(tmp_path):
    # Group rendering cannot publish disclosure details; source text never enters storage.
    with services(tmp_path / 's' / 'db') as (ss, aa):
        service = service_class()(ss[0])
        before = business_rows(aa[0])
        api = QueryAPI(ordinary())
        operation = service.register('om_assignment', api, **PRIVATE)
        assert service.register('om_assignment', api, **PRIVATE) == operation
        dm = json.loads(service.render(operation, 'dm', 'pending'))['zh_cn']
        assert dm['title'] == '协作操作确认'
        assert all(e['tag'] == 'text' for row in dm['content'] for e in row)
        for state, expected in [('sent', '这项操作需要决定，详细说明已发私信'),
            ('pending', '这项操作需要决定，私信投递正在核对'),
            ('unknown', '这项操作需要决定，私信投递正在核对'),
            ('rejected', '这项操作需要决定，私信暂未送达')]:
            content = service.render(operation, 'group', state)
            post = json.loads(content)['zh_cn']
            assert post['title'] == '协作决定状态'
            assert post['content'] == [[{'tag': 'at', 'user_id': USER},
                {'tag': 'text', 'text': expected + '。操作：' + operation['key'] + '。'}]]
            assert all(v not in content for k, v in PRIVATE.items() if k != 'risk')
        assert business_rows(aa[0]) == before
        assert 'PRIVATE_ORIGINAL_REQUEST' not in '\n'.join(aa[0].ledger.db.iterdump())


@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('change', ['app', 'user', 'sender_type', 'chat', 'deleted', 'missing_deleted',
    'parent', 'root', 'multi_mentions', 'wrong_mention', 'invalid_time', 'missing_time',
    'before_notice', 'notice_before_original', 'reply_post', 'text_scope', 'oversized',
    'notice_body', 'notice_key', 'notice_title', 'notice_v2', 'notice_style', 'notice_app',
    'notice_target', 'notice_deleted', 'notice_chat', 'not_sent', 'source_text', 'source_user',
    'source_mention', 'source_group', 'source_peer', 'source_deleted', 'dm_not_sent', 'dm_body',
    'dm_chat_binding', 'dm_receipt_binding'])
def test_every_invalid_chain_cannot_record_a_decision(tmp_path, channel, change):
    # Each mutation invalidates a provenance or same-operation boundary.
    with channel_services(tmp_path) as (service, api, key):
        c = api.responses['om_' + channel + '_reply']['data']['items'][0]
        n = api.responses['om_' + channel + '_notice']['data']['items'][0]
        o = api.responses['om_assignment']['data']['items'][0]
        dm = api.responses['om_dm_notice']['data']['items'][0]
        db = service.store.ledger.db
        if change == 'app': api.app_id = 'cli_other'
        elif change == 'user': c['sender']['id'] = 'ou_other'
        elif change == 'sender_type': c['sender']['sender_type'] = 'app'
        elif change == 'chat': c['chat_id'] = 'oc_other'
        elif change == 'deleted': c['deleted'] = True
        elif change == 'missing_deleted': c.pop('deleted')
        elif change == 'parent': c['parent_id'] = 'om_other'
        elif change == 'root': c['root_id'] = 'om_other'
        elif change == 'multi_mentions': c['mentions'] = o['mentions'] * 2
        elif change == 'wrong_mention': c['mentions'] = [dict(id='ou_other', id_type='open_id', key='@_user_1')]
        elif change == 'invalid_time': c['create_time'] = '-1'
        elif change == 'missing_time': c.pop('create_time')
        elif change == 'before_notice': c['create_time'] = '1000000'
        elif change == 'notice_before_original': n['create_time'] = '999000'
        elif change == 'reply_post': c['msg_type'] = 'post'
        elif change == 'text_scope': c['body']['content'] = json.dumps({'text': '同意，但删除文件'})
        elif change == 'oversized': c['body']['content'] = json.dumps({'text': '同意' + ' ' * 32768})
        elif change == 'notice_body': n['body']['content'] = n['body']['content'].replace('操作：', '更改操作：')
        elif change == 'notice_key': n['body']['content'] = n['body']['content'].replace(key, '00000000-0000-0000-0000-000000000000')
        elif change == 'notice_title': n['body']['content'] = n['body']['content'].replace('协作', '错误')
        elif change == 'notice_v2':
            p = json.loads(n['body']['content']); p['zh_cn']['content_v2'] = [[{'tag': 'text', 'text': '不同说明'}]]
            n['body']['content'] = json.dumps(p)
        elif change == 'notice_style':
            p = json.loads(n['body']['content']); p['zh_cn']['content'][0][-1]['style'] = ['bold']
            n['body']['content'] = json.dumps(p)
        elif change == 'notice_app': n['sender']['id'] = 'cli_other'
        elif change == 'notice_target':
            n['mentions'] = [dict(id='ou_other', id_type='open_id', key='@_user_1')]
        elif change == 'notice_deleted': n['deleted'] = True
        elif change == 'notice_chat': n['chat_id'] = 'oc_other'
        elif change == 'not_sent': db.execute("UPDATE decision_channel_deliveries SET state='unknown' WHERE key=? AND channel=?", (key, channel))
        elif change == 'source_text': o['body']['content'] += ' '
        elif change == 'source_user': o['sender']['id'] = 'ou_other'
        elif change == 'source_mention': o['mentions'][0]['id'] = 'ou_other'
        elif change == 'source_group': o['chat_id'] = 'oc_other'
        elif change == 'source_peer': o['sender'] = dict(id='cli_codex', id_type='app_id', sender_type='app')
        elif change == 'source_deleted': o['deleted'] = True
        elif change == 'dm_not_sent': db.execute("UPDATE decision_channel_deliveries SET state='unknown' WHERE key=? AND channel='dm'", (key,))
        elif change == 'dm_body': dm['body']['content'] = dm['body']['content'].replace('目的：', '新目的：')
        elif change == 'dm_chat_binding': db.execute("UPDATE decision_channel_deliveries SET chat_id=? WHERE key=? AND channel='dm'", (MUSE.chat_id, key))
        elif change == 'dm_receipt_binding': db.execute("UPDATE decision_channel_deliveries SET receipt='om_other' WHERE key=? AND channel='dm'", (key,))
        before = list(db.iterdump())
        with pytest.raises(LedgerError): service.record(key, c['message_id'], api)
        assert service.store.decision(key) is None
        assert list(db.iterdump()) == before


@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('text,expected', [('同意。', 'confirmed'), ('确认执行！', 'confirmed'),
    ('不同意', 'declined'), ('取消', 'declined')])
@pytest.mark.parametrize('mention', [False, True])
def test_exact_old_b_tokens_with_optional_genuine_self_mention(tmp_path, channel, text, expected, mention):
    # Genuine native mention is stripped once; exact original B grammar is preserved.
    with channel_services(tmp_path) as (service, api, key):
        c = api.responses['om_' + channel + '_reply']['data']['items'][0]
        if mention:
            c['mentions'] = [dict(id=MUSE.bindings[MUSE.agent], id_type='open_id', key='@_user_1')]
        c['body']['content'] = json.dumps({'text': ('@_user_1 ' if mention else '') + text})
        assert service.record(key, c['message_id'], api)['decision'] == expected


@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('text', ['好的', '可以考虑', '同意\n执行其他操作', '不同意执行；同意',
    '引用：同意', 'approved=true', '@_user_1 同意', '同意但稍后', '[fac/1] 同意'])
def test_ambiguous_or_new_scope_is_never_a_decision(tmp_path, channel, text):
    with channel_services(tmp_path) as (service, api, key):
        c = api.responses['om_' + channel + '_reply']['data']['items'][0]
        c['body']['content'] = json.dumps({'text': text})
        with pytest.raises(LedgerError): service.record(key, c['message_id'], api)
        assert service.store.decision(key) is None


def test_first_choice_survives_restart_but_all_original_evidence_is_rechecked(tmp_path):
    # A second channel's valid choice cannot hide edited/deleted first evidence.
    with channel_services(tmp_path) as (service, api, key):
        first = service.record(key, 'om_dm_reply', api)
        c = api.responses['om_group_reply']['data']['items'][0]
        c['body']['content'] = json.dumps({'text': '不同意'})
        with pytest.raises(LedgerError): service.record(key, 'om_group_reply', api)
    with services(tmp_path / 's' / 'db') as (ss, aa):
        service = service_class()(ss[0])
        assert service.check(key, api) == first
        api.responses['om_dm_reply']['data']['items'][0]['body']['content'] = json.dumps({'text': '确认'})
        with pytest.raises(LedgerError): service.check(key, api)
        c['body']['content'] = json.dumps({'text': '同意'})
        with pytest.raises(LedgerError): service.record(key, 'om_group_reply', api)
        assert service.store.ledger.db.execute('SELECT count(*) FROM decision_channel_decisions').fetchone()[0] == 1


@pytest.mark.parametrize('sender', ['codex', 'hermes'])
def test_peer_original_cannot_enter_new_channel_mode(tmp_path, sender):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        service = service_class()(ss[0])
        with pytest.raises(LedgerError): service.register('om_assignment', QueryAPI(ordinary(sender)), **PRIVATE)
        assert aa[0].ledger.db.execute('SELECT count(*) FROM decision_channel_operations').fetchone()[0] == 0


def test_legacy_registered_confirmation_routes_to_original_b_without_new_channels(tmp_path):
    from test_confirmation_service import confirmation_chain, decision
    with services(tmp_path / 's' / 'db') as (ss, aa):
        key, api = confirmation_chain(ss[0])
        first = decision(ss[0]).record(key, 'om_confirmation', api)
        service = service_class()(ss[0])
        disclosure = {k: v for k, v in ss[0].store.get(key).items() if k in PRIVATE}
        before = list(aa[0].ledger.db.iterdump())
        registration = service.register('om_assignment', api, **disclosure)
        assert registration['mode'] == 'legacy' and registration['decision'] == 'confirmed'
        expected = first | {'channel': 'group', 'host_acceptance': 'unsupported'}
        assert service.record(key, 'om_confirmation', api) == service.check(key, api) == expected
        assert aa[0].ledger.db.execute('SELECT count(*) FROM decision_channel_operations').fetchone()[0] == 0
        assert list(aa[0].ledger.db.iterdump()) == before
        with pytest.raises(LedgerError): service.register('om_assignment', api, **(disclosure | {'purpose': '新范围'}))
        api.responses['om_confirmation']['data']['items'][0]['deleted'] = True
        with pytest.raises(LedgerError): service.check(key, api)


def test_legacy_old_a_never_creates_pending_confirmation_or_fabricates_choice(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        item = register(ss[0])
        service = service_class()(ss[0])
        api = QueryAPI(ordinary())
        before = list(aa[0].ledger.db.iterdump())
        registration = service.register('om_assignment', api, **PRIVATE)
        assert registration['mode'] == 'legacy'
        assert service.record(item['key'], 'om_no_such_reply', api) == service.check(item['key'], api)
        assert 'decision' not in service.check(item['key'], api)
        assert list(aa[0].ledger.db.iterdump()) == before


def test_match_reads_official_parent_without_writing_and_ordinary_returns_none(tmp_path):
    # Registered receipts, not model-provided operation keys, select the route.
    with channel_services(tmp_path) as (service, api, key):
        before = list(service.store.ledger.db.iterdump())
        assert service.match('om_dm_reply', api) == {'key': key, 'channel': 'dm', 'confirmation_message_id': 'om_dm_reply'}
        assert service.match('om_group_reply', api) == {'key': key, 'channel': 'group', 'confirmation_message_id': 'om_group_reply'}
        assert service.match('om_assignment', api) is None
        ordinary_reply = deepcopy(api.responses['om_dm_reply'])
        m = ordinary_reply['data']['items'][0]
        m.update(message_id='om_unregistered', parent_id='om_unregistered_notice')
        api.responses[m['message_id']] = ordinary_reply
        parent = deepcopy(api.responses['om_dm_notice'])
        parent['data']['items'][0]['message_id'] = 'om_unregistered_notice'
        api.responses['om_unregistered_notice'] = parent
        assert service.match(m['message_id'], api) is None
        m['body']['content'] = json.dumps({'text': '[fac/1] control'})
        assert service.match(m['message_id'], api) is None
        assert list(service.store.ledger.db.iterdump()) == before


@pytest.mark.parametrize('failure,expected', [(None, 'sent'), ('reject', 'rejected'), ('unknown', 'unknown')])
def test_send_orders_dm_before_group_with_private_sdk_payload_and_safe_outcomes(tmp_path, failure, expected):
    from decision_channel_helpers import RemoteDriver
    from collab_probe.decision_channel_store import read_channel_status
    with channel_services(tmp_path, channels=()) as (service, api, key):
        driver = RemoteDriver(service, api, failure=failure)
        dm = service.flush_one(driver, api)
        assert dm == {'key': key, 'channel': 'dm', 'state': expected, 'host_acceptance': 'unsupported'}
        group_driver = RemoteDriver(service, api)
        group = service.flush_one(group_driver, api)
        assert group['channel'] == 'group' and group['state'] == 'sent'
        dmrequest = driver.requests[0]
        assert dict(dmrequest.queries)['receive_id_type'] == 'open_id'
        assert dmrequest.request_body.receive_id == USER
        assert 'PRIVATE_PURPOSE' in dmrequest.request_body.content
        grouprequest = group_driver.requests[0]
        assert dict(grouprequest.queries)['receive_id_type'] == 'chat_id'
        assert grouprequest.request_body.receive_id == MUSE.chat_id
        assert all(v not in grouprequest.request_body.content for k, v in PRIVATE.items() if k != 'risk')
        stored_group = service.store.delivery(key, 'group')['content']
        assert '已发私信' in stored_group if expected == 'sent' else '已发私信' not in stored_group
        status = read_channel_status(MUSE, tmp_path / 's' / 'db')
        serialized = json.dumps(status) + json.dumps(dm)
        assert all(canary not in serialized for canary in ['PRIVATE_PURPOSE', 'PRIVATE_IMPACT', 'PRIVATE_REASON',
            'PRIVATE_BASIS', 'PRIVATE_TIMEOUT_CONTENT', 'PRIVATE_ORIGINAL_REQUEST'])
        assert service.flush_one(driver, api) is None


def test_decide_first_suppresses_only_pending_channel_without_send(tmp_path):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path, channels=('dm',)) as (service, api, key):
        service.record(key, 'om_dm_reply', api)
        assert service.flush_one(RemoteDriver(service, api), api) is None
        assert service.store.delivery(key, 'group')['state'] == 'obsolete'


def test_send_reauthenticates_source_and_does_not_claim_changed_operation(tmp_path):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path, channels=()) as (service, api, key):
        before = list(service.store.ledger.db.iterdump())
        api.responses['om_assignment']['data']['items'][0]['body']['content'] += ' '
        with pytest.raises(LedgerError): service.flush_one(RemoteDriver(service, api), api)
        assert list(service.store.ledger.db.iterdump()) == before


def test_send_without_driver_callback_stays_unknown_and_never_fabricates_binding(tmp_path):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path, channels=()) as (service, api, key):
        result = service.flush_one(RemoteDriver(service, api, callback=False), api)
        assert result['state'] == 'unknown'
        item = service.store.delivery(key, 'dm')
        assert item['receipt'] is item['chat_id'] is None
        assert service.reconcile(key, 'dm', RemoteDriver(service, api), api,
            start_time=0, end_time=int(item['attempted_at']) + 10)['state'] == 'unknown'


@pytest.mark.parametrize('channel', ['dm', 'group'])
def test_unknown_reconcile_uses_saved_exact_binding_and_never_resends(tmp_path, channel):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path, channels=(channel,)) as (service, api, key):
        item = service.store.delivery(key, channel)
        service.store.ledger.db.execute("UPDATE decision_channel_deliveries SET state='unknown' WHERE key=? AND channel=?", (key, channel))
        driver = RemoteDriver(service, api)
        result = service.reconcile(key, channel, driver, api,
            start_time=0, end_time=int(item['attempted_at']) + 10)
        assert result == {'key': key, 'channel': channel, 'state': 'sent', 'host_acceptance': 'unsupported'}
        current = service.store.delivery(key, channel)
        assert (current['receipt'], current['chat_id'], current['uuid'], current['content']) == (
            item['receipt'], item['chat_id'], item['uuid'], item['content'])
        assert driver.requests == []


@pytest.mark.parametrize('change', ['source', 'notice', 'app', 'missing_binding', 'changed_binding', 'pagination', 'bounds'])
def test_reconcile_cannot_accept_untrusted_or_incomplete_evidence(tmp_path, change):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path, channels=('dm',)) as (service, api, key):
        item = service.store.delivery(key, 'dm')
        db = service.store.ledger.db
        db.execute("UPDATE decision_channel_deliveries SET state='unknown' WHERE key=? AND channel='dm'", (key,))
        driver = RemoteDriver(service, api)
        if change == 'source': api.responses['om_assignment']['data']['items'][0]['deleted'] = True
        elif change == 'notice': api.responses['om_dm_notice']['data']['items'][0]['body']['content'] = '{}'
        elif change == 'app': api.app_id = 'cli_other'
        elif change == 'missing_binding': db.execute("UPDATE decision_channel_deliveries SET chat_id=NULL WHERE key=? AND channel='dm'", (key,))
        elif change == 'changed_binding':
            driver.find = lambda *args, **kwargs: dict(message_id='om_other', chat_id='oc_other')
        elif change == 'pagination': driver.failure = 'unknown'
        before = list(db.iterdump())
        if change in {'source', 'app', 'bounds'}:
            with pytest.raises(LedgerError): service.reconcile(key, 'dm', driver, api,
                start_time=0, end_time=0 if change == 'bounds' else int(item['attempted_at']) + 10)
        else:
            result = service.reconcile(key, 'dm', driver, api,
                start_time=0, end_time=int(item['attempted_at']) + 10)
            assert result['state'] == 'unknown'
        assert list(db.iterdump()) == before


def test_send_record_and_reconcile_share_original_cross_process_network_lock(tmp_path):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path) as (service, api, key):
        with service.notifications.network_lock() as acquired:
            assert acquired
            assert service.record(key, 'om_dm_reply', api) is None
            assert service.flush_one(RemoteDriver(service, api), api) is None
            assert service.reconcile(key, 'dm', RemoteDriver(service, api), api, start_time=0, end_time=10) is None


def test_group_reply_cannot_precede_the_formal_dm_disclosure(tmp_path):
    # A group reply before the private disclosure exists is not informed intent.
    with channel_services(tmp_path) as (service, api, key):
        api.responses['om_dm_notice']['data']['items'][0]['create_time'] = '1003000'
        with pytest.raises(LedgerError): service.record(key, 'om_group_reply', api)
        assert service.store.decision(key) is None


@pytest.mark.parametrize('channel', ['dm', 'group'])
def test_server_empty_style_user_name_and_equal_content_v2_are_only_enrichments(tmp_path, channel):
    # Server display enrichment is accepted; authenticated semantic rows stay exact.
    with channel_services(tmp_path) as (service, api, key):
        n = api.responses['om_' + channel + '_notice']['data']['items'][0]
        p = json.loads(n['body']['content'])['zh_cn']
        for row in p['content']:
            for node in row:
                node['style'] = []
                if node['tag'] == 'at':
                    node['user_name'] = '原本人'
                    node['user_id'] = '@_user_1'
        p['content_v2'] = deepcopy(p['content'])
        n['body']['content'] = json.dumps(p)
        assert service.record(key, 'om_' + channel + '_reply', api)['decision'] == 'confirmed'


@pytest.mark.parametrize('change', ['runtime', 'receipt_uuid', 'reply_root', 'reply_time', 'source_version'])
def test_check_refetches_every_recorded_first_evidence_field(tmp_path, change):
    with channel_services(tmp_path) as (service, api, key):
        first = service.record(key, 'om_dm_reply', api)
        db = service.store.ledger.db
        if change == 'runtime': db.execute("UPDATE runtime_identity SET scope='cli_foreign:oc_foreign'")
        elif change == 'receipt_uuid': db.execute("UPDATE decision_channel_deliveries SET uuid='wrong' WHERE key=? AND channel='dm'", (key,))
        elif change == 'reply_root': api.responses['om_dm_reply']['data']['items'][0]['root_id'] = 'om_other'
        elif change == 'reply_time': api.responses['om_dm_reply']['data']['items'][0]['create_time'] = '1002500'
        elif change == 'source_version': api.responses['om_assignment']['data']['items'][0]['body']['content'] += ' '
        with pytest.raises(LedgerError): service.check(key, api)
        assert service.store.decision(key)['confirmation_message'] == first['confirmation_message']


def test_legacy_race_reuses_real_old_b_chain_after_releasing_new_lock(tmp_path):
    # A historical/racing old B row must be checked instead of copied into new decisions.
    from collab_probe.notification_store import DISCLOSURE_FIELDS
    from uuid import NAMESPACE_URL, uuid5
    from test_confirmation_service import confirmation_chain, decision
    with services(tmp_path / 's' / 'db') as (ss, aa):
        key, old_api = confirmation_chain(ss[0])
        first = decision(ss[0]).record(key, 'om_confirmation', old_api)
        service = service_class()(ss[0])
        snapshot = ss[0].snapshot('om_assignment', old_api)
        disclosure = {k: ss[0].store.get(key)[k] for k in DISCLOSURE_FIELDS}
        # Seed the historical duplicated operation; public registration forbids it.
        db = aa[0].ledger.db
        with aa[0].ledger.transaction():
            db.execute('INSERT INTO decision_channel_operations VALUES (?,?,?,?,?,?)',
                       (key, snapshot['message'], snapshot['version'], json.dumps(snapshot), json.dumps(disclosure), 1))
            for channel in ('dm', 'group'):
                uuid = str(uuid5(NAMESPACE_URL, 'fac-channel/1/' + MUSE.scope + '/' + key + '/' + channel))
                db.execute("INSERT INTO decision_channel_deliveries (key,channel,uuid,state,created_at) VALUES (?,?,?,'pending',1)",
                           (key, channel, uuid))
        operation = service.store.get(key)
        api = QueryAPI(*old_api.responses.values())
        dm = delivered(service, api, operation, 'dm')
        reply(api, dm)
        actual_legacy = service._legacy_decision
        queries = []
        def race_lookup(operation_key):
            queries.append(operation_key)
            return None if len(queries) == 1 else actual_legacy(operation_key)
        service._legacy_decision = race_lookup
        actual_get = api.get_message
        def legacy_get(mid):
            if mid == 'om_confirmation':
                with ss[0].network_lock() as acquired:
                    assert acquired, 'legacy verification must run after releasing new lock'
            return actual_get(mid)
        api.get_message = legacy_get
        assert service.record(key, 'om_dm_reply', api) == first | {'channel': 'group', 'host_acceptance': 'unsupported'}
        assert service.store.decision(key) is None
        assert service.check(key, api)['confirmation_message'] == 'om_confirmation'
        with aa[0].ledger.transaction():
            d = operation['disclosure'] | {'purpose': 'changed disclosure'}
            db.execute('UPDATE decision_channel_operations SET disclosure=? WHERE key=?', (json.dumps(d), key))
        with pytest.raises(LedgerError): service.check(key, api)


@pytest.mark.parametrize('key', ['not-a-uuid', '', None, '42925324-35FC-5468-BE49-0B1ABD08E093'])
def test_invalid_operation_key_is_a_safe_error_without_writes(tmp_path, key):
    with channel_services(tmp_path) as (service, api, _):
        before = list(service.store.ledger.db.iterdump())
        with pytest.raises(LedgerError): service.record(key, 'om_dm_reply', api)
        with pytest.raises(LedgerError): service.check(key, api)
        assert list(service.store.ledger.db.iterdump()) == before


def test_all_original_business_tables_and_feedback_rows_remain_unchanged(tmp_path):
    from decision_channel_helpers import RemoteDriver
    with channel_services(tmp_path, channels=()) as (service, api, key):
        db = service.store.ledger.db
        tables = [r['name'] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
                  if not r['name'].startswith('decision_channel_')]
        before = {table: [tuple(r) for r in db.execute('SELECT * FROM ' + table)] for table in tables}
        driver = RemoteDriver(service, api)
        service.flush_one(driver, api)
        service.flush_one(driver, api)
        notice = api.responses['om_dm_created']['data']['items'][0]
        reply(api, notice)
        first = service.record(key, 'om_dm_reply', api)
        assert service.check(key, api) == first
        assert {table: [tuple(r) for r in db.execute('SELECT * FROM ' + table)] for table in tables} == before


def test_two_real_processes_record_the_same_chain_once_without_business_mutation(tmp_path):
    import subprocess
    import sys
    with channel_services(tmp_path) as (service, api, key):
        source = tmp_path / 'responses.json'
        source.write_text(json.dumps(api.responses))
        before = service.store.ledger.db.execute('SELECT count(*) FROM jobs').fetchone()[0]
    code = '''
import json,sys,time
from pathlib import Path
sys.path.insert(0,str(Path.cwd()/'tests'))
from notification_helpers import services
from decision_channel_helpers import service_class
from test_muse_adapter import QueryAPI
with services(Path(sys.argv[1])) as (ss,aa):
 service=service_class()(ss[0])
 api=QueryAPI(*json.loads(Path(sys.argv[2]).read_text()).values())
 for _ in range(100):
  result=service.record(sys.argv[3],'om_dm_reply',api)
  if result is not None:
   print(json.dumps(result));break
  time.sleep(.01)
 else:raise RuntimeError('record retry exhausted')
'''
    args = [sys.executable, '-c', code, str(tmp_path / 's' / 'db'), str(source), key]
    children = [subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(2)]
    try:
        result = []
        for child in children:
            out, err = child.communicate(timeout=8)
            assert child.returncode == 0 and err == ''
            result.append(json.loads(out))
        assert result[0] == result[1] and result[0]['decision'] == 'confirmed'
        with services(tmp_path / 's' / 'db') as (ss, aa):
            assert aa[0].ledger.db.execute('SELECT count(*) FROM decision_channel_decisions').fetchone()[0] == 1
            assert aa[0].ledger.db.execute('SELECT count(*) FROM jobs').fetchone()[0] == before
    finally:
        for child in children:
            if child.poll() is None:
                child.kill(); child.communicate(timeout=3)
